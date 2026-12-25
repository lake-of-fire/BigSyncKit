//
//  RealmSwiftAdapter+InboundCommitAndConflict.swift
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
import libzstd

extension RealmSwiftAdapter {
    @BigSyncBackgroundActor
    public func changeFeedServerBootstrapCursorIsResumable(
        accountScopeIdentifier: String,
        epoch: Int,
        mode: ChangeFeedResetMode,
        requireCommittedCursor: Bool
    ) async throws -> Bool {
        try await ensureSetup()
        try Task.checkCancellation()
        guard !cancelSync,
              activeAccountScopeIdentifier == accountScopeIdentifier,
              !activeContainerIdentifier.isEmpty else {
            throw CancellationError()
        }
        guard let persistenceRealm = realmProvider?.persistenceRealm else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
        let snapshot = committedRealmReadSnapshot(in: persistenceRealm)
        guard let state = snapshot.object(
            ofType: RebuildProvenanceState.self,
            forPrimaryKey: RebuildProvenanceState.primaryKeyValue
        ),
        state.accountScopeIdentifier == accountScopeIdentifier,
        state.epoch == epoch,
        changeFeedResetMode(for: state) == mode,
        state.isActive,
        state.serverBootstrapStarted,
        !isCompletedChangeFeedReset(state) else {
            return false
        }
        let liveCursor = snapshot.objects(ServerToken.self).first?.token
        let head = snapshot.object(
            ofType: BigSyncInboundPageReceipt.self,
            forPrimaryKey: BigSyncInboundPageReceipt.canonicalID
        )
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
        if let liveCursor {
            return head.map {
                namespace.matches($0)
                    && $0.nextCursorDigestHex == Self.inboundCursorDigestHex(liveCursor)
            } ?? false
        }
        return !requireCommittedCursor && head == nil
    }

    @BigSyncBackgroundActor
    public func commitInboundPage(_ page: InboundPageCommit) async throws {
        try await ensureSetup()
        guard let persistenceRealm = realmProvider?.persistenceRealm else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
        guard let accountScopeIdentifier = activeAccountScopeIdentifier,
              !activeContainerIdentifier.isEmpty else {
            throw RealmSwiftInboundPageCommitError
                .transportNamespaceUnavailable
        }
        let committedPersistence = committedRealmReadSnapshot(in: persistenceRealm)
        let namespace = InboundPageNamespace(
            accountScopeIdentifier: accountScopeIdentifier,
            containerIdentifier: activeContainerIdentifier,
            databaseScopeRawValue: activeDatabaseScopeRawValue,
            zoneOwnerName: recordZoneID.ownerName,
            zoneName: recordZoneID.zoneName,
            replicaActivationIdentifier:
                activeReplicaBindingGenerationIdentifier
                    ?? Self.unboundReplicaActivationIdentifier,
            changeFeedEpoch: committedPersistence.object(
                ofType: RebuildProvenanceState.self,
                forPrimaryKey: RebuildProvenanceState.primaryKeyValue
            )?.epoch ?? 0
        )
        for result in page.liveResults {
            let event = result.event
            guard event.zoneName == namespace.zoneName,
                  event.zoneOwnerName == namespace.zoneOwnerName else {
                throw RealmSwiftInboundPageCommitError
                    .eventOutsideAdapterZone(recordName: event.recordName)
            }
        }
        for result in page.deletionResults {
            let event = result.event
            guard event.zoneName == namespace.zoneName,
                  event.zoneOwnerName == namespace.zoneOwnerName else {
                throw RealmSwiftInboundPageCommitError
                    .eventOutsideAdapterZone(recordName: event.recordName)
            }
        }

        try Self.validateInboundPageShape(page)
        let expectedPreviousCursor = page.previousCursor?.serializedData
        let nextCursor = page.nextCursor.serializedData

        try Task.checkCancellation()
        guard !cancelSync else { throw CancellationError() }
        let expectedCancellationGeneration = cancellationGeneration
#if DEBUG
        try _testBeforeCursorTrackingWrite?()
#endif
        try await persistenceRealm.asyncWritePreservingOwnership {
            try requireCurrentTransport(
                namespace,
                cancellationGeneration: expectedCancellationGeneration
            )
            guard (persistenceRealm.object(
                ofType: RebuildProvenanceState.self,
                forPrimaryKey: RebuildProvenanceState.primaryKeyValue
            )?.epoch ?? 0) == namespace.changeFeedEpoch else {
                throw CancellationError()
            }
            try Self.commitInboundPage(
                page,
                namespace: namespace,
                expectedPreviousCursor: expectedPreviousCursor,
                nextCursor: nextCursor,
                cancellationGeneration: expectedCancellationGeneration,
                collectsCommittedInboundIdentities:
                    committedInboundIdentityDeliveryEnabled,
                in: persistenceRealm
            )
        }
    }

    @BigSyncBackgroundActor
    public func pendingCommittedInboundIdentityBatch() throws
        -> CommittedInboundIdentityBatch? {
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        guard let persistenceRealm = realmProvider?.persistenceRealm else { return nil }
        // The domain callback consumes durable page identities. A different
        // tracking writer may have provisional replacement bytes or removal.
        let snapshot = committedRealmReadSnapshot(in: persistenceRealm)
        try validateOwner()
        guard let delivery = snapshot.object(
                ofType: BigSyncPendingInboundIdentityDelivery.self,
                forPrimaryKey: BigSyncPendingInboundIdentityDelivery.canonicalID
              ), !delivery.deliveryID.isEmpty else { return nil }
        var latest = [String: CommittedInboundIdentity]()
        func merge(_ encoded: Data) throws {
            for identity in try JSONDecoder().decode(
                [CommittedInboundIdentity].self,
                from: encoded
            ) {
                latest[identity.entityType + "\0" + identity.recordName] =
                    identity
            }
        }
        // A migrated v19 aggregate is the oldest durable input. Later page
        // batches overwrite it in committed cursor order.
        if !delivery.encodedIdentities.isEmpty {
            try merge(delivery.encodedIdentities)
        }
        for encodedPage in delivery.encodedIdentityPageBatches {
            try merge(encodedPage)
        }
        let identities = latest.values.sorted {
            ($0.entityType, $0.recordName) < ($1.entityType, $1.recordName)
        }
        return CommittedInboundIdentityBatch(
            deliveryID: delivery.deliveryID,
            identities: identities
        )
    }

    @BigSyncBackgroundActor
    public func acknowledgeCommittedInboundIdentityBatch(
        deliveryID: String
    ) async throws {
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        guard let persistenceRealm = realmProvider?.persistenceRealm else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
#if DEBUG
        try await _testBeforeInboundIdentityAcknowledgementTrackingWrite?()
#endif
        try validateOwner()
        try await persistenceRealm.asyncWritePreservingOwnership {
            try validateOwner()
            guard let delivery = persistenceRealm.object(
                ofType: BigSyncPendingInboundIdentityDelivery.self,
                forPrimaryKey: BigSyncPendingInboundIdentityDelivery.canonicalID
            ), delivery.deliveryID == deliveryID else { return }
            persistenceRealm.delete(delivery)
            try validateOwner()
        }
        try validateOwner()
    }

    struct InboundPageNamespace {
        let accountScopeIdentifier: String
        let containerIdentifier: String
        let databaseScopeRawValue: Int
        let zoneOwnerName: String
        let zoneName: String
        let replicaActivationIdentifier: String
        let changeFeedEpoch: Int

        func matches(_ receipt: BigSyncInboundPageReceipt) -> Bool {
            receipt.accountScopeIdentifier == accountScopeIdentifier
                && receipt.containerIdentifier == containerIdentifier
                && receipt.databaseScopeRawValue == databaseScopeRawValue
                && receipt.zoneOwnerName == zoneOwnerName
                && receipt.zoneName == zoneName
                && receipt.replicaActivationIdentifier
                    == replicaActivationIdentifier
                && receipt.changeFeedEpoch == changeFeedEpoch
        }

        func matches(
            _ quarantine: BigSyncInboundSemanticQuarantine
        ) -> Bool {
            quarantine.accountScopeIdentifier == accountScopeIdentifier
                && quarantine.containerIdentifier == containerIdentifier
                && quarantine.databaseScopeRawValue == databaseScopeRawValue
                && quarantine.zoneOwnerName == zoneOwnerName
                && quarantine.zoneName == zoneName
                && quarantine.replicaActivationIdentifier
                    == replicaActivationIdentifier
                && quarantine.changeFeedEpoch == changeFeedEpoch
        }
    }

    @BigSyncBackgroundActor
    func activeTransportMatches(
        _ namespace: InboundPageNamespace
    ) -> Bool {
        activeAccountScopeIdentifier == namespace.accountScopeIdentifier
            && activeContainerIdentifier == namespace.containerIdentifier
            && activeDatabaseScopeRawValue
                == namespace.databaseScopeRawValue
            && recordZoneID.ownerName == namespace.zoneOwnerName
            && recordZoneID.zoneName == namespace.zoneName
            && (activeReplicaBindingGenerationIdentifier
                ?? Self.unboundReplicaActivationIdentifier)
                == namespace.replicaActivationIdentifier
    }

    /// Realm may suspend before beginning an async write. Recheck both the
    /// cancellation generation and the exact account/binding at the write
    /// boundary so an older run cannot publish into a replacement run.
    @BigSyncBackgroundActor
    func requireCurrentTransport(
        _ namespace: InboundPageNamespace,
        cancellationGeneration expectedCancellationGeneration: UInt64
    ) throws {
        try Task.checkCancellation()
        guard !cancelSync,
              cancellationGeneration == expectedCancellationGeneration,
              activeTransportMatches(namespace) else {
            throw CancellationError()
        }
    }

    private struct InboundQuarantineTransition {
        let quarantinedLineageIDs: Set<String>
        let supersededLineageIDs: [String]
    }

    private struct InboundRecordIdentity: Hashable {
        let entityType: String
        let zoneOwnerName: String
        let zoneName: String
        let recordName: String

        init(_ event: InboundEventIdentity) {
            entityType = event.entityType
            zoneOwnerName = event.zoneOwnerName
            zoneName = event.zoneName
            recordName = event.recordName
        }

        init(_ quarantine: BigSyncInboundSemanticQuarantine) {
            entityType = quarantine.entityType
            zoneOwnerName = quarantine.zoneOwnerName
            zoneName = quarantine.zoneName
            recordName = quarantine.recordName
        }
    }

    private static func validateInboundPageShape(
        _ page: InboundPageCommit
    ) throws {
        var representedRecordIDs = Set<String>()
        func validate(
            _ event: InboundEventIdentity,
            expectedOrdinal: Int,
            eventKind: String
        ) throws {
            guard event.ordinal == expectedOrdinal else {
                throw RealmSwiftInboundPageCommitError.invalidEventOrdinal(
                    eventKind: eventKind,
                    expected: expectedOrdinal,
                    actual: event.ordinal
                )
            }
            guard !event.entityType.isEmpty else {
                throw RealmSwiftInboundPageCommitError
                    .invalidEventEntityType(recordName: event.recordName)
            }
            let transportID = event.zoneOwnerName + "\0"
                + event.zoneName + "\0" + event.recordName
            guard representedRecordIDs.insert(transportID).inserted else {
                throw RealmSwiftInboundPageCommitError.duplicateInboundEvent(
                    recordName: event.recordName
                )
            }
        }

        for (expected, result) in page.liveResults.enumerated() {
            try validate(
                result.event,
                expectedOrdinal: expected,
                eventKind: "live"
            )
        }
        for (expected, result) in page.deletionResults.enumerated() {
            try validate(
                result.event,
                expectedOrdinal: expected,
                eventKind: "deletion"
            )
        }
    }

    static func commitInboundPage(
        _ page: InboundPageCommit,
        namespace: InboundPageNamespace,
        expectedPreviousCursor: Data?,
        nextCursor: Data,
        cancellationGeneration: UInt64,
        collectsCommittedInboundIdentities: Bool,
        in realm: Realm
    ) throws {
        let liveCurrentCursor = realm.objects(ServerToken.self).first?.token
        guard liveCurrentCursor == expectedPreviousCursor else {
            throw RealmSwiftInboundPageCommitError.previousCursorMismatch
        }
        let previousCursorDigestHex = inboundCursorDigestHex(
            expectedPreviousCursor
        )
        let nextCursorDigestHex = inboundCursorDigestHex(nextCursor)

        let head = realm.object(
            ofType: BigSyncInboundPageReceipt.self,
            forPrimaryKey: BigSyncInboundPageReceipt.canonicalID
        )
        if let head {
            guard namespace.matches(head) else {
                throw RealmSwiftInboundPageCommitError.receiptNamespaceMismatch
            }
            guard head.nextCursorDigestHex == previousCursorDigestHex else {
                throw RealmSwiftInboundPageCommitError.receiptCursorMismatch
            }
        }
        let previousPageSequence = head?.pageSequence ?? 0
        guard previousPageSequence < Int64.max else {
            throw RealmSwiftInboundPageCommitError.pageSequenceExhausted
        }
        try validateDeferredRelationshipBacking(for: page, in: realm)
        let pageSequence = previousPageSequence + 1
        let transition = try inboundQuarantineTransition(
            for: page,
            namespace: namespace,
            pageSequence: pageSequence,
            cancellationGeneration: cancellationGeneration,
            in: realm
        )
        let outcomeDigestHex = inboundPageOutcomeDigestHex(
            page,
            accountScopeIdentifier: namespace.accountScopeIdentifier,
            containerIdentifier: namespace.containerIdentifier,
            databaseScopeRawValue: namespace.databaseScopeRawValue,
            activationIdentifier: namespace.replicaActivationIdentifier,
            changeFeedEpoch: namespace.changeFeedEpoch,
            pageSequence: pageSequence,
            previousCursorDigestHex: previousCursorDigestHex,
            nextCursorDigestHex: nextCursorDigestHex,
            supersededLineageIDs: transition.supersededLineageIDs
        )
        let retainedReceiptID = "semantic-" + outcomeDigestHex

        let replacedReceiptIDs = try bindQuarantines(
            transition.quarantinedLineageIDs,
            pageSequence: pageSequence,
            receiptID: retainedReceiptID,
            outcomeDigestHex: outcomeDigestHex,
            in: realm
        )
        let retiredReceiptIDs = try retireQuarantines(
            transition.supersededLineageIDs,
            in: realm
        ).union(replacedReceiptIDs)

        let acceptedEventCount = page.liveResults.count
            + page.deletionResults.count
        let committedAt = Date()
        upsertInboundPageReceipt(
            id: BigSyncInboundPageReceipt.canonicalID,
            isHead: true,
            namespace: namespace,
            pageSequence: pageSequence,
            previousCursorDigestHex: previousCursorDigestHex,
            nextCursorDigestHex: nextCursorDigestHex,
            outcomeDigestHex: outcomeDigestHex,
            acceptedEventCount: acceptedEventCount,
            supersededLineageIDs: transition.supersededLineageIDs,
            committedAt: committedAt,
            in: realm
        )
        if !transition.quarantinedLineageIDs.isEmpty {
            upsertInboundPageReceipt(
                id: retainedReceiptID,
                isHead: false,
                namespace: namespace,
                pageSequence: pageSequence,
                previousCursorDigestHex: previousCursorDigestHex,
                nextCursorDigestHex: nextCursorDigestHex,
                outcomeDigestHex: outcomeDigestHex,
                acceptedEventCount: acceptedEventCount,
                supersededLineageIDs: transition.supersededLineageIDs,
                committedAt: committedAt,
                in: realm
            )
        }
        removeUnreferencedPageReceipts(
            retiredReceiptIDs,
            in: realm
        )

        let serverToken = realm.objects(ServerToken.self).first
            ?? ServerToken()
        if serverToken.realm == nil {
            realm.add(serverToken)
        }
        serverToken.token = nextCursor
        if collectsCommittedInboundIdentities {
            try appendPendingInboundIdentities(for: page, in: realm)
        }
    }

    private static func appendPendingInboundIdentities(
        for page: InboundPageCommit,
        in realm: Realm
    ) throws {
        let pageIdentities = page.liveResults.compactMap { result ->
            CommittedInboundIdentity? in
            switch result.disposition {
            case .applied, .unchanged, .preservedImmutable, .deferred:
                return CommittedInboundIdentity(
                    entityType: result.event.entityType,
                    recordName: result.event.recordName,
                    disposition: .upsert
                )
            case .validatedAuthoritativeOwnUpload, .preservedPendingLocal,
                 .quarantined,
                 .ignoredExplicitAuthority:
                return nil
            }
        } + page.deletionResults.compactMap { result ->
            CommittedInboundIdentity? in
            switch result.disposition {
            case .appliedTombstone, .alreadyDeleted:
                return CommittedInboundIdentity(
                    entityType: result.event.entityType,
                    recordName: result.event.recordName,
                    disposition: .delete
                )
            case .preservedNewerLive, .quarantined,
                 .ignoredExplicitAuthority:
                return nil
            }
        }
        guard !pageIdentities.isEmpty else { return }

        let delivery = realm.object(
            ofType: BigSyncPendingInboundIdentityDelivery.self,
            forPrimaryKey: BigSyncPendingInboundIdentityDelivery.canonicalID
        ) ?? BigSyncPendingInboundIdentityDelivery()
        delivery.deliveryID = UUID().uuidString
        delivery.encodedIdentityPageBatches.append(
            try JSONEncoder().encode(pageIdentities)
        )
        realm.add(delivery, update: .modified)
    }

    /// A deferred disposition is durable only when its relationship work is
    /// present in the persistence Realm. The cursor must not acknowledge an
    /// event whose caller merely claims that relationship work was retained.
    private static func validateDeferredRelationshipBacking(
        for page: InboundPageCommit,
        in realm: Realm
    ) throws {
        let deferredResults = page.liveResults.compactMap { result -> (
            recordName: String,
            expectedCount: Int
        )? in
            guard case let .deferred(expectedCount) = result.disposition else {
                return nil
            }
            return (result.event.recordName, expectedCount)
        }
        guard !deferredResults.isEmpty else { return }

        let recordNames = deferredResults.map(\.recordName)
        var actualCounts = [String: Int]()
        for relationship in realm.objects(PendingRelationship.self).filter(
            "forSyncedEntity.identifier IN %@",
            recordNames
        ) {
            guard let recordName = relationship.forSyncedEntity?.identifier
            else { continue }
            actualCounts[recordName, default: 0] += 1
        }
        for result in deferredResults {
            let actualCount = actualCounts[result.recordName, default: 0]
            let expectedCount = result.expectedCount
            guard expectedCount > 0, actualCount == expectedCount else {
                throw RealmSwiftInboundPageCommitError
                    .deferredRelationshipBackingMismatch(
                        recordName: result.recordName,
                        expectedCount: expectedCount,
                        actualCount: actualCount
                    )
            }
        }
    }

    private static func inboundQuarantineTransition(
        for page: InboundPageCommit,
        namespace: InboundPageNamespace,
        pageSequence: Int64,
        cancellationGeneration: UInt64,
        in realm: Realm
    ) throws -> InboundQuarantineTransition {
        let evidence = page.liveResults.compactMap(\.identityQuarantineEvidence)
            + page.deletionResults.compactMap(\.identityQuarantineEvidence)
        guard evidence.allSatisfy({ $0.cancellationGeneration == cancellationGeneration }) else {
            throw CancellationError()
        }
        let quarantinedEvents = page.liveResults.compactMap { result in
            if case let .quarantined(lineageID) = result.disposition {
                return (lineageID, result.event, "live", result.identityQuarantineEvidence?.currentObservationIdentifier)
            }
            return nil
        } + page.deletionResults.compactMap { result in
            if case let .quarantined(lineageID) = result.disposition {
                return (lineageID, result.event, "deletion", result.identityQuarantineEvidence?.currentObservationIdentifier)
            }
            return nil
        }
        for (lineageID, event, eventKind, observedImportRun) in quarantinedEvents {
            guard let quarantine = realm.object(
                ofType: BigSyncInboundSemanticQuarantine.self,
                forPrimaryKey: lineageID
            ), namespace.matches(quarantine) else {
                throw RealmSwiftInboundPageCommitError
                    .missingQuarantineBacking(lineageID: lineageID)
            }
            guard quarantine.recordName == event.recordName,
                  quarantine.entityType == event.entityType,
                  quarantine.eventKind == eventKind else {
                throw RealmSwiftInboundPageCommitError
                    .quarantineEventMismatch(lineageID: lineageID)
            }
            if let observedImportRun, observedImportRun != quarantine.importRunIdentifier {
                throw RealmSwiftInboundPageCommitError.quarantineObservationChanged(lineageID: lineageID)
            }
        }
        let quarantinedLineageIDs = Set(quarantinedEvents.map(\.0))

        // A later committed disposition for the same exact record supersedes
        // older receipted quarantine evidence even when the new disposition
        // is itself quarantined. The new lineage remains the blocker; keeping
        // every malformed revision would turn this recovery table into an
        // event ledger.
        let supersedingRecords = Set(
            page.liveResults.compactMap { result in
                switch result.disposition {
                case .applied, .unchanged,
                     .validatedAuthoritativeOwnUpload, .preservedPendingLocal,
                     .preservedImmutable, .deferred, .quarantined:
                    InboundRecordIdentity(result.event)
                case .ignoredExplicitAuthority:
                    nil
                }
            } + page.deletionResults.compactMap { result in
                switch result.disposition {
                case .appliedTombstone, .alreadyDeleted,
                     .preservedNewerLive, .quarantined:
                    InboundRecordIdentity(result.event)
                case .ignoredExplicitAuthority:
                    nil
                }
            }
        )
        var priorObservations = [InboundRecordIdentity: [InboundIdentityQuarantineEvidence.Observation]]()
        for result in page.liveResults {
            guard let evidence = result.identityQuarantineEvidence else { continue }
            switch result.disposition {
            case .applied, .unchanged, .validatedAuthoritativeOwnUpload,
                 .preservedPendingLocal, .preservedImmutable, .deferred:
                priorObservations[InboundRecordIdentity(result.event)] = evidence.priorUnreceiptedObservations
            case .ignoredExplicitAuthority, .quarantined:
                break
            }
        }
        for result in page.deletionResults {
            guard let evidence = result.identityQuarantineEvidence else { continue }
            switch result.disposition {
            case .alreadyDeleted, .preservedNewerLive:
                priorObservations[InboundRecordIdentity(result.event)] = evidence.priorUnreceiptedObservations
            case .appliedTombstone, .quarantined, .ignoredExplicitAuthority:
                break
            }
        }
        let supersededLineageIDs: [String]
        if supersedingRecords.isEmpty {
            supersededLineageIDs = []
        } else {
            // `recordName` is indexed. Restrict the proof walk to records
            // represented by this page instead of scanning every historical
            // quarantine on every cursor commit.
            supersededLineageIDs = realm.objects(
                BigSyncInboundSemanticQuarantine.self
            ).filter(
                "recordName IN %@",
                Array(Set(supersedingRecords.map(\.recordName)))
            ).filter { quarantine in
                let identity = InboundRecordIdentity(quarantine)
                guard !quarantinedLineageIDs.contains(quarantine.lineageID),
                      namespace.matches(quarantine), supersedingRecords.contains(identity) else { return false }
                if quarantine.committedPageSequence == 0 {
                    // A coalesced feed can skip a revision seen by a direct lookup.
                    // Only a validated outcome that witnessed this exact observation
                    // before admission can retire it. A new observation keeps its block.
                    return quarantine.committedPageReceiptID.isEmpty
                        && quarantine.committedPageOutcomeDigestHex.isEmpty
                        && priorObservations[identity]?.contains(.init(
                            lineageID: quarantine.lineageID,
                            importRunIdentifier: quarantine.importRunIdentifier
                        )) == true
                }
                return quarantine.committedPageSequence > 0
                    && quarantine.committedPageSequence < pageSequence
                    && hasValidCommitProof(
                        for: quarantine,
                        namespace: namespace,
                        in: realm
                    )
            }.map(\.lineageID).sorted()
        }
        return InboundQuarantineTransition(
            quarantinedLineageIDs: quarantinedLineageIDs,
            supersededLineageIDs: supersededLineageIDs
        )
    }

    static func hasValidCommitProof(
        for quarantine: BigSyncInboundSemanticQuarantine,
        namespace: InboundPageNamespace,
        in realm: Realm
    ) -> Bool {
        guard !quarantine.committedPageReceiptID.isEmpty,
              !quarantine.committedPageOutcomeDigestHex.isEmpty,
              let receipt = realm.object(
                ofType: BigSyncInboundPageReceipt.self,
                forPrimaryKey: quarantine.committedPageReceiptID
              ) else {
            return false
        }
        return !receipt.isHead
            && namespace.matches(receipt)
            && receipt.pageSequence == quarantine.committedPageSequence
            && receipt.outcomeDigestHex
                == quarantine.committedPageOutcomeDigestHex
    }

    private static func bindQuarantines(
        _ lineageIDs: Set<String>,
        pageSequence: Int64,
        receiptID: String,
        outcomeDigestHex: String,
        in realm: Realm
    ) throws -> Set<String> {
        var replacedReceiptIDs = Set<String>()
        for lineageID in lineageIDs {
            guard let quarantine = realm.object(
                ofType: BigSyncInboundSemanticQuarantine.self,
                forPrimaryKey: lineageID
            ) else {
                throw RealmSwiftInboundPageCommitError
                    .missingQuarantineBacking(lineageID: lineageID)
            }
            if !quarantine.committedPageReceiptID.isEmpty,
               quarantine.committedPageReceiptID != receiptID {
                replacedReceiptIDs.insert(
                    quarantine.committedPageReceiptID
                )
            }
            quarantine.committedPageSequence = pageSequence
            quarantine.committedPageReceiptID = receiptID
            quarantine.committedPageOutcomeDigestHex = outcomeDigestHex
        }
        return replacedReceiptIDs
    }

    private static func retireQuarantines(
        _ lineageIDs: [String],
        in realm: Realm
    ) throws -> Set<String> {
        var receiptIDs = Set<String>()
        for lineageID in lineageIDs {
            guard let quarantine = realm.object(
                ofType: BigSyncInboundSemanticQuarantine.self,
                forPrimaryKey: lineageID
            ) else {
                throw RealmSwiftInboundPageCommitError
                    .missingQuarantineBacking(lineageID: lineageID)
            }
            if !quarantine.committedPageReceiptID.isEmpty {
                receiptIDs.insert(quarantine.committedPageReceiptID)
            }
            realm.delete(quarantine)
        }
        return receiptIDs
    }

    /// A semantic receipt exists only to prove a still-live quarantine. Once
    /// the last quarantine using that proof is retired, the current page head
    /// is sufficient evidence for the committed cursor transition.
    static func removeUnreferencedPageReceipts(
        _ candidateIDs: Set<String>,
        in realm: Realm
    ) {
        guard !candidateIDs.isEmpty else { return }
        let referencedIDs = Set(
            realm.objects(BigSyncInboundSemanticQuarantine.self)
                .map(\.committedPageReceiptID)
        )
        for receiptID in candidateIDs
        where receiptID != BigSyncInboundPageReceipt.canonicalID
            && !referencedIDs.contains(receiptID) {
            guard let receipt = realm.object(
                ofType: BigSyncInboundPageReceipt.self,
                forPrimaryKey: receiptID
            ), !receipt.isHead else { continue }
            realm.delete(receipt)
        }
    }

    private static func upsertInboundPageReceipt(
        id: String,
        isHead: Bool,
        namespace: InboundPageNamespace,
        pageSequence: Int64,
        previousCursorDigestHex: String,
        nextCursorDigestHex: String,
        outcomeDigestHex: String,
        acceptedEventCount: Int,
        supersededLineageIDs: [String],
        committedAt: Date,
        in realm: Realm
    ) {
        let receipt: BigSyncInboundPageReceipt
        if let existing = realm.object(
            ofType: BigSyncInboundPageReceipt.self,
            forPrimaryKey: id
        ) {
            receipt = existing
        } else {
            receipt = BigSyncInboundPageReceipt()
            receipt.id = id
            realm.add(receipt)
        }
        receipt.isHead = isHead
        receipt.accountScopeIdentifier = namespace.accountScopeIdentifier
        receipt.containerIdentifier = namespace.containerIdentifier
        receipt.databaseScopeRawValue = namespace.databaseScopeRawValue
        receipt.zoneOwnerName = namespace.zoneOwnerName
        receipt.zoneName = namespace.zoneName
        receipt.replicaActivationIdentifier =
            namespace.replicaActivationIdentifier
        receipt.changeFeedEpoch = namespace.changeFeedEpoch
        receipt.pageSequence = pageSequence
        receipt.previousCursorDigestHex = previousCursorDigestHex
        receipt.nextCursorDigestHex = nextCursorDigestHex
        receipt.outcomeDigestHex = outcomeDigestHex
        receipt.acceptedEventCount = acceptedEventCount
        receipt.supersededLineageIDs.removeAll()
        receipt.supersededLineageIDs.append(
            objectsIn: supersededLineageIDs
        )
        receipt.committedAt = committedAt
    }

    private static func inboundCursorDigestHex(_ cursor: Data?) -> String {
        var framed = Data([cursor == nil ? 0 : 1])
        if let cursor {
            var length = UInt64(cursor.count).bigEndian
            withUnsafeBytes(of: &length) {
                framed.append(contentsOf: $0)
            }
            framed.append(cursor)
        }
        return SHA256.hash(data: framed).map {
            String(format: "%02x", $0)
        }.joined()
    }

    private static func inboundPageOutcomeDigestHex(
        _ page: InboundPageCommit,
        accountScopeIdentifier: String,
        containerIdentifier: String,
        databaseScopeRawValue: Int,
        activationIdentifier: String,
        changeFeedEpoch: Int,
        pageSequence: Int64,
        previousCursorDigestHex: String,
        nextCursorDigestHex: String,
        supersededLineageIDs: [String]
    ) -> String {
        var framed = Data()
        func append(_ value: String) {
            let bytes = Data(value.utf8)
            var length = UInt64(bytes.count).bigEndian
            withUnsafeBytes(of: &length) {
                framed.append(contentsOf: $0)
            }
            framed.append(bytes)
        }
        func appendEvent(
            kind: String,
            event: InboundEventIdentity,
            disposition: String
        ) {
            append(kind)
            append(String(event.ordinal))
            append(event.zoneOwnerName)
            append(event.zoneName)
            append(event.entityType)
            append(event.recordName)
            append(disposition)
        }

        append("BigSyncInboundPageReceipt.v2")
        append(accountScopeIdentifier)
        append(containerIdentifier)
        append(String(databaseScopeRawValue))
        append(activationIdentifier)
        append(String(changeFeedEpoch))
        append(String(pageSequence))
        append(previousCursorDigestHex)
        append(nextCursorDigestHex)
        for result in page.liveResults {
            appendEvent(
                kind: "live",
                event: result.event,
                disposition: inboundDispositionDescription(
                    result.disposition
                )
            )
        }
        for result in page.deletionResults {
            appendEvent(
                kind: "deletion",
                event: result.event,
                disposition: inboundDispositionDescription(
                    result.disposition
                )
            )
        }
        for lineageID in supersededLineageIDs {
            append("superseded")
            append(lineageID)
        }
        return SHA256.hash(data: framed).map {
            String(format: "%02x", $0)
        }.joined()
    }

    private static func inboundDispositionDescription(
        _ disposition: InboundLiveDisposition
    ) -> String {
        switch disposition {
        case .applied: "applied"
        case .unchanged: "unchanged"
        case .validatedAuthoritativeOwnUpload:
            "validated-authoritative-own-upload"
        case let .preservedPendingLocal(generation):
            "preserved-pending-local:\(generation)"
        case .preservedImmutable: "preserved-immutable"
        case let .deferred(relationshipCount):
            "deferred:\(relationshipCount)"
        case let .quarantined(lineageID):
            "quarantined:\(lineageID)"
        case .ignoredExplicitAuthority: "ignored-explicit-authority"
        }
    }

    private static func inboundDispositionDescription(
        _ disposition: InboundDeletionDisposition
    ) -> String {
        switch disposition {
        case .appliedTombstone: "applied-tombstone"
        case .alreadyDeleted: "already-deleted"
        case let .preservedNewerLive(generation):
            "preserved-newer-live:\(generation)"
        case let .quarantined(lineageID):
            "quarantined:\(lineageID)"
        case .ignoredExplicitAuthority: "ignored-explicit-authority"
        }
    }
}

@BigSyncBackgroundActor
final class ZSTDCompressor {
    /// A single shared compressor instance for the entire app.
    static let shared = ZSTDCompressor()
    private static let maximumDecompressedBytes: UInt64 = 64 * 1024 * 1024

    private let cdict: OpaquePointer?
    private let ddict: OpaquePointer?
    private let cctx: OpaquePointer?
    private let dctx: OpaquePointer?

    private init() {
        guard let dictURL = Bundle.module.url(forResource: "ckrecordDictionary", withExtension: nil, subdirectory: "zstd"),
              let data = try? Data(contentsOf: dictURL) else {
            fatalError("Error: Failed to load zstd dictionary during init")
        }

        let level: Int32 = 1
        let tempCDict = data.withUnsafeBytes {
            ZSTD_createCDict($0.baseAddress, data.count, level)
        }
        if tempCDict == nil {
            fatalError("Failed to create ZSTD dictionaries.")
        }
        self.cdict = tempCDict

        let tempDDict = data.withUnsafeBytes {
            ZSTD_createDDict($0.baseAddress, data.count)
        }
        if tempDDict == nil {
            fatalError("Failed to create ZSTD dictionaries.")
        }
        self.ddict = tempDDict
        self.cctx = ZSTD_createCCtx()
        self.dctx = ZSTD_createDCtx()
    }

    /// Compress the provided data using the cached dictionary and reusable context.
    func compress(data: Data) throws -> Data? {
        guard let cdict, let cctx else {
            return nil
        }

        let bound = ZSTD_compressBound(data.count)
        try Task.checkCancellation()
        let dstBuffer = UnsafeMutablePointer<UInt8>.allocate(capacity: bound)
        defer { dstBuffer.deallocate() }
        try Task.checkCancellation()

        let compressedSize = try data.withUnsafeBytes {
            try Task.checkCancellation()
            return ZSTD_compress_usingCDict(
                cctx,
                dstBuffer,
                bound,
                $0.baseAddress,
                data.count,
                cdict
            )
        }

        if ZSTD_isError(compressedSize) != 0 {
            print("Zstd compression error: \(String(cString: ZSTD_getErrorName(compressedSize)))")
            return nil
        }

        try Task.checkCancellation()
        return Data(bytes: dstBuffer, count: compressedSize)
    }

    /// Decompress data using the cached dictionary and reusable context.
    func decompress(data: Data) -> Data? {
        guard let ddict, let dctx, !data.isEmpty else {
            return nil
        }

        return data.withUnsafeBytes { srcBuffer -> Data? in
            let expectedSize = ZSTD_getFrameContentSize(srcBuffer.baseAddress, srcBuffer.count)
            guard expectedSize != ZSTD_CONTENTSIZE_ERROR,
                  expectedSize != ZSTD_CONTENTSIZE_UNKNOWN,
                  expectedSize <= Self.maximumDecompressedBytes else {
                return nil
            }
            let capacity = Int(expectedSize)
            if capacity == 0 {
                return Data()
            }
            let dstBuffer = UnsafeMutablePointer<UInt8>.allocate(capacity: capacity)
            defer { dstBuffer.deallocate() }

            let actualSize = ZSTD_decompress_usingDDict(
                dctx,
                dstBuffer,
                capacity,
                srcBuffer.baseAddress,
                srcBuffer.count,
                ddict
            )

            if ZSTD_isError(actualSize) != 0 {
                print("Zstd decompression error: \(String(cString: ZSTD_getErrorName(actualSize)))")
                return nil
            }

            return Data(bytes: dstBuffer, count: actualSize)
        }
    }
}


// MARK: Atomic comparison-base accounting

extension RealmSwiftAdapter {
    @BigSyncBackgroundActor
    var recordRebaseContext: BigSyncRecordRebaseContext? {
        guard mergePolicy == .custom, delegate == nil, recordProcessingDelegate == nil,
              let account = activeAccountScopeIdentifier,
              let binding = activeReplicaBindingGenerationIdentifier,
              !activeContainerIdentifier.isEmpty else { return nil }
        return BigSyncRecordTransport(containerIdentifier: activeContainerIdentifier,
            databaseScopeRawValue: activeDatabaseScopeRawValue, zoneID: recordZoneID)
            .context(account: account, binding: binding)
    }

    @BigSyncBackgroundActor
    func shouldRebaseTrackedDeletion(_ entity: SyncedEntity) throws -> Bool {
        guard entity.entityState == .deletedLocally,
              recordRebaseContext != nil,
              let realm = realmProvider?.targetReaderRealmPerSchemaName[entity.entityType],
              BigSyncRecordBaseline.isEnabled(in: realm) else { return false }
        let snapshot = committedRealmReadSnapshot(in: realm)
        guard let mutation = snapshot.object(ofType: BigSyncPendingMutation.self,
                                          forPrimaryKey: entity.identifier),
              pendingMutationIsEligibleForActiveTransport(mutation),
              let type = realmObjectClass(name: entity.entityType),
              let identifier = getObjectIdentifier(for: entity),
              let object = snapshot.object(ofType: type, forPrimaryKey: identifier) else { return false }
        // A pre-upgrade journal may still be in the physical deletion lane.
        if BigSyncRecordLifecycle.usesVersionedNoteDeletion(type) { return true }
        guard case .lifetimeBundle = try recordRebasePolicy(for: object) else { return false }
        // Admission does not choose the winner. applyRecordRebase re-resolves
        // current values, binding and generation inside the target transaction.
        // Non-lifetime and disabled models keep the established deletion fence.
        return true
    }

    func recordRebasePolicy(for object: Object) throws -> BigSyncRecordRebasePolicy {
        let declaration = type(of: object) as? BigSyncRecordRebasePolicyProviding.Type
        let declared = declaration?.bigSyncRecordRebasePolicy
        _ = try BigSyncCompiledRecordContract.compile(object)
        if declared == .disabled { return .disabled }
        guard BigSyncRecordFingerprint.supports(object) else {
            // Undeclared legacy models retain their original behavior. An
            // explicit declaration must not look enabled while silently using
            // whole-record replacement for an unsupported relationship/type.
            if declared != nil {
                let field = BigSyncRecordFingerprint.properties(of: object).first {
                    switch $0.type {
                    case .int, .bool, .float, .double, .string, .date, .data, .UUID: false
                    default: true
                    }
                }
                throw BigSyncRecordRebaseError.unsupportedField(field?.name ?? object.objectSchema.className)
            }
            return .disabled
        }
        if let policy = declared {
            // Semantic payloads cannot be assembled property-by-property.
            // Reject invalid declarations before the first baseline is stored,
            // not only after a pending local mutation happens to exercise it.
            if object is BigSyncInboundSemanticRecordValidating
                || object is BigSyncInboundSemanticReplacementValidating {
                let identity = type(of: object) as? BigSyncInboundSemanticIdentityValidating.Type
                let allowed = identity?.independentlyMergeableIdentityMetadata ?? []
                guard case let .lifetimeBundle(_, fields) = policy, fields.isSubset(of: allowed) else {
                    throw BigSyncRecordRebaseError.invalidPolicy
                }
            }
            if case let .lifetimeBundle(field, independent) = policy {
                let properties = BigSyncRecordFingerprint.properties(of: object)
                guard let property = properties.first(where: { $0.name == field }),
                      !property.isArray, !property.isSet, !property.isMap,
                      property.type == .string || property.type == .UUID,
                      !independent.contains(field),
                      independent.isSubset(of: Set(properties.map(\.name))) else {
                    throw BigSyncRecordRebaseError.invalidPolicy
                }
            }
            return policy
        }
        if object is BigSyncAuthoritativeServerSnapshotModel
            || object is BigSyncInboundSemanticRecordValidating
            || object is BigSyncInboundSemanticReplacementValidating {
            return .disabled
        }
        // Schema availability is not adoption. An ordinary model must declare
        // even atomic comparison deliberately; unrelated models keep their path.
        return .disabled
    }

    /// Decode using the normal transport decoder into an unmanaged receiver.
    /// Object relationships are excluded by capability admission above.
    func decodedComparisonObject(_ record: CKRecord, type: Object.Type) throws -> Object {
        try Self.decodeComparisonRecord(record, type: type, adapter: self)
    }

    /// Offline note deletion has the authored Realm and a staged archive,
    /// but no running adapter. Use the same comparison codec in both paths.
    static func decodeComparisonRecord(
        _ record: CKRecord, type: Object.Type, adapter: RealmSwiftAdapter? = nil
    ) throws -> Object {
        let object = type.init()
        var pendingRelationships = [PendingRelationshipRequest]()
        try applyTransportedFields(
            adapter: adapter,
            in: record,
            to: object,
            traversal: .comparison,
            syncedEntityIdentifier: record.recordID.recordName,
            pendingRelationships: &pendingRelationships
        )
        return object
    }

    private func prefersIncomingComparison(
        local: Object, remote: Object, localFields: [String: Data], remoteFields: [String: Data]
    ) -> Bool {
        for key in ["explicitlyModifiedAt", "modifiedAt"] {
            let lhs = ((local[key] as? Date) ?? .distantPast).timeIntervalSinceReferenceDate
            let rhs = ((remote[key] as? Date) ?? .distantPast).timeIntervalSinceReferenceDate
            if (lhs * 1_000).rounded() != (rhs * 1_000).rounded() { return rhs > lhs }
        }
        // Equal record clocks must not mean "whoever arrived last".
        for key in localFields.keys.sorted() {
            if let lhs = localFields[key], let rhs = remoteFields[key], lhs != rhs {
                return lhs.lexicographicallyPrecedes(rhs)
            }
        }
        return true
    }

    enum RecordApplication {
        case notAdopted
        case committed(changedModel: Bool)
        case preservedPendingLocal(generation: String)
        case preservedDeletion
        case unresolved(String)
    }

    @BigSyncBackgroundActor
    func applyRecordRebase(
        record: CKRecord, objectType: Object.Type, objectIdentifier: any Sendable,
        existingObject: Object?, context: BigSyncRecordRebaseContext, in realm: Realm
    ) throws -> RecordApplication {
        guard objectType is BigSyncRecordRebasePolicyProviding.Type,
              BigSyncRecordBaseline.isEnabled(in: realm) else { return .notAdopted }
        let object = existingObject ?? objectType.init()
        let policy = try recordRebasePolicy(for: object)
        guard policy != .disabled else { return .notAdopted }
        let contract = try BigSyncCompiledRecordContract.compile(object)
        if contract != nil { try requireRecordEvidenceSchema(in: realm, entityType: objectType.className()) }
        try context.validate(in: realm)
        let name = record.recordID.recordName
        let pending = realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)
        if let pending {
            guard pending.replicaBindingGenerationIdentifier == context.binding,
                  pending.accountScopeIdentifier == nil || pending.accountScopeIdentifier == context.account else {
                throw CancellationError()
            }
        }
        var preservesValidatedPredecessor = false
        if let validator = objectType as? BigSyncInboundSemanticReplacementValidating.Type {
            do {
                guard try validator.inboundSemanticReplacementDisposition(
                    record, existingObject: existingObject
                ) == .applyIncomingRecord else { return .notAdopted }
            } catch {
                guard pending != nil, let existingObject,
                      let predecessor = objectType as? BigSyncInboundPendingSemanticReplacementValidating.Type else {
                    throw error
                }
                try predecessor.validateInboundSemanticPredecessorOfPendingMutation(
                    record, existingObject: existingObject)
                preservesValidatedPredecessor = true
            }
        }
        let remoteObject = try decodedComparisonObject(record, type: objectType)
        let remote = try BigSyncRecordFingerprint.fields(of: remoteObject)
        let local = try BigSyncRecordFingerprint.fields(of: object)
        let localDeleted = (object as? SoftDeletable)?.isDeleted == true
        let remoteDeleted = (remoteObject as? SoftDeletable)?.isDeleted == true
        let stored = realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name)
        let currentNamespaceBase = stored.flatMap {
            ($0.namespace == context.namespace || ($0.isComparisonInvalidated && $0.namespace.isEmpty))
                ? $0 : nil
        }
        let acceptedBase = currentNamespaceBase?.isComparisonInvalidated == false
            && currentNamespaceBase.map({ base in
                contract.map { $0.acceptsBaselineSignature(base.schemaSignature) }
                    ?? base.schemaSignature.isEmpty
            }) == true
            ? try currentNamespaceBase?.checkedFieldDigests() : nil
        var base = acceptedBase
        var submittedLiveNoteText: Data?
        if let contract, let submitted = matchingSubmission(recordName: name, context: context, in: realm),
           contract.acceptsBaselineSignature(submitted.schemaSignature),
           submitted.comparisonRevision == currentNamespaceBase?.revision {
            if contract.declaration.deletion == .versionedNote, localDeleted,
               submitted.fields["isDeleted"] != local["isDeleted"] {
                submittedLiveNoteText = submitted.fields["text"]
            }
            if try submitted.checkedFieldDigests() == remote {
                base = remote
            } else if contract.declaration.deletion == .versionedNote,
                      localDeleted, !remoteDeleted,
                      submitted.fields["isDeleted"] == local["isDeleted"],
                      submitted.payload.count <= BigSyncRecordEvidenceLimits.maximumRecordBytes,
                      try PropertyListDecoder().decode(BigSyncRecordPayload.self, from: submitted.payload)
                        .supersededNoteDigest == BigSyncRecordPayload.noteDigest(remote) {
                // The missing reply belonged to our exact former live value.
                // Observing it before or after staging deletion must agree.
                base = remote
            }
        }
        func lifetime(_ value: Object) -> String? {
            guard case let .lifetimeBundle(field, _) = policy else { return nil }
            if let uuid = value[field] as? UUID { return uuid.uuidString.lowercased() }
            return value[field] as? String
        }
        if case .lifetimeBundle = policy {
            try BigSyncLifetimeID.validate(lifetime(object))
            try BigSyncLifetimeID.validate(lifetime(remoteObject))
        }
        if preservesValidatedPredecessor {
            guard let pending else {
                throw BigSyncSemanticAdmissionUnavailable(
                    entityType: objectType.className()
                )
            }
            // This validated exception admits the observed server baseline,
            // never property-level replacement of a pending bound catalog.
            // Retiring its uncertain candidate also prevents a fetch/reprepare
            // loop that could otherwise starve unrelated upload work.
            _ = try applyComparisonFields([], record: record, decoded: remoteObject, object: object,
                isNew: false, objectIdentifier: objectIdentifier, local: local,
                remote: remote, pending: true,
                preservesPendingMutationGeneration: true,
                context: context, in: realm)
            if let submitted = matchingSubmission(recordName: name, context: context, in: realm) {
                realm.delete(submitted)
            }
            return .preservedPendingLocal(generation: pending.generation)
        }
        let decision = try BigSyncRecordReconciliationPlanner.plan(
            base: base, local: local, remote: remote, policy: policy,
            contract: contract?.declaration, pending: pending != nil,
            existing: existingObject != nil,
            localDeleted: localDeleted, remoteDeleted: remoteDeleted,
            localLifetime: lifetime(object), remoteLifetime: lifetime(remoteObject),
            preferRemote: prefersIncomingComparison(local: object, remote: remoteObject,
                                                     localFields: local, remoteFields: remote))
        switch decision {
        case .preservePhysicalDeletion:
            return .preservedDeletion
        case .needsResolution:
            guard let contract, let pending else { throw BigSyncRecordRebaseError.missingBaseline(name) }
            if !contract.declaration.preserveConflictingFields.isEmpty,
               (object as? SoftDeletable)?.isDeleted != true,
               (remoteObject as? SoftDeletable)?.isDeleted != true {
                let copied = try BigSyncRecordEvidenceStore(context: context, realm: realm).preserveNoteCopy(
                    losingObject: object, record: record, fieldNames: contract.declaration.preserveConflictingFields)
                let changed = try applyComparisonFields(Set(remote.keys), record: record, decoded: remoteObject, object: object,
                    isNew: existingObject == nil, objectIdentifier: objectIdentifier,
                    local: local, remote: remote, pending: true, context: context, in: realm)
                if let submission = matchingSubmission(recordName: name, context: context, in: realm) { realm.delete(submission) }
                return .committed(changedModel: changed || copied)
            }
            let conflict = try preserveUnbasedConflict(record: record, object: object,
                generation: pending.generation,
                revision: stored.flatMap {
                    ($0.namespace == context.namespace || ($0.isComparisonInvalidated && $0.namespace.isEmpty))
                        ? $0.revision : nil
                },
                signature: contract.signature, context: context, in: realm)
            return .unresolved(conflict)
        case let .commit(transition):
            var copied = false
            if contract?.declaration.deletion == .versionedNote, localDeleted || remoteDeleted {
                let evidence = BigSyncRecordEvidenceStore(context: context, realm: realm)
                // The authored deletion covers the working text and any
                // superseded local save, even when the first server delivery
                // changes only its attachment fields or precedes staging.
                if localDeleted, let pending {
                    if let superseded = try evidence.admitPendingDeletion(record: record,
                        generation: pending.generation, contract: contract, revision: currentNamespaceBase?.revision),
                       !remoteDeleted, superseded == BigSyncRecordPayload.noteDigest(remote) {
                        base = remote
                    }
                    if (object["text"] as? String)?.isEmpty == false, let text = local["text"] {
                        try evidence.rememberDeletedNoteText(text, record: record)
                    }
                    if let submittedLiveNoteText {
                        try evidence.rememberDeletedNoteText(submittedLiveNoteText, record: record)
                    }
                }
                // A marker can arrive before upload preparation, or through a
                // peer. Remember only an accepted live ancestor, never the
                // unconfirmed local or remote edit under consideration.
                if remoteDeleted || pending != nil, let acceptedBase,
                   acceptedBase["isDeleted"] != (remoteDeleted ? remote : local)["isDeleted"],
                   let text = acceptedBase["text"] {
                    try evidence.rememberDeletedNoteText(text, record: record)
                }
                // Compare the live side with the accepted ancestor, never the
                // blank tombstone. An unbased edit cannot be proven redundant.
                // The same transaction journals the copy and accepts the new
                // tag. Redelivery and other devices derive the same copy UUID.
                let liveObject = localDeleted ? remoteObject : object
                if pending != nil || (localDeleted && base == local),
                   localDeleted != remoteDeleted,
                   (liveObject["text"] as? String)?.isEmpty == false,
                   (localDeleted ? remote : local)["text"] != base?["text"],
                   !(remoteDeleted && base == nil
                        && evidence.isUneditedRecoveryCopy(object, record: record, fields: local)) {
                    copied = try evidence.preserveNoteCopy(losingObject: liveObject, record: record, fieldNames: ["text"])
                }
            } else if let contract, let base {
                copied = try preserveConflictingTextIfNeeded(object: object, remoteObject: remoteObject,
                    record: record, base: base, local: local, remote: remote,
                    selected: transition.incomingFields, contract: contract, context: context, in: realm)
            }
            let changed = try applyComparisonFields(transition.incomingFields, record: record, decoded: remoteObject, object: object,
                isNew: existingObject == nil, objectIdentifier: objectIdentifier,
                local: local, remote: remote, pending: pending != nil, context: context, in: realm)
            if let submission = matchingSubmission(recordName: name, context: context, in: realm) {
                realm.delete(submission)
            }
            for openConflict in realm.objects(BigSyncRecordConflict.self).where({
                $0.namespace == context.namespace
                    && $0.recordName == name
                    && !$0.isResolved
                    && !$0.isPreservationReceipt
            }) {
                openConflict.isResolved = true
            }
            return .committed(changedModel: changed || copied)
        }
    }

    // Caller owns this Realm's executor and final write transaction. Inbound
    // import and explicit conflict resolution use different existing actors;
    // no managed object crosses that boundary through this synchronous helper.
    private func applyComparisonFields(
        _ incoming: Set<String>, record: CKRecord, decoded: Object, object: Object, isNew: Bool,
        objectIdentifier: any Sendable, local: [String: Data], remote: [String: Data],
        pending: Bool,
        preservesPendingMutationGeneration: Bool = false,
        context: BigSyncRecordRebaseContext, in realm: Realm
    ) throws -> Bool {
        precondition(realm.isInWriteTransaction)
        var merged = local
        for key in incoming { merged[key] = remote[key] }
        if isNew {
            object.setValue(objectIdentifier, forKey: object.objectSchema.primaryKeyProperty!.name)
            realm.add(object)
        }
        let adopted = type(of: object) is BigSyncRecordContractProviding.Type
        func apply(_ property: Property) throws {
            if adopted {
                object.setValue(decoded[property.name], forKey: property.name)
            } else {
                // This opt-in policy must not reinterpret omitted values on
                // unrelated legacy rebase-policy-only models.
                try applyChange(property: property, record: record, object: object,
                                syncedEntityIdentifier: record.recordID.recordName)
            }
        }
        for property in BigSyncRecordFingerprint.properties(of: object)
            where incoming.contains(property.name) {
            try apply(property)
        }
        if merged == remote {
            for property in object.objectSchema.properties
                where BigSyncRecordLifecycle.metadataFields(for: object).contains(property.name) {
                try apply(property)
            }
        }
        if adopted {
#if DEBUG
            try _testAfterComparisonApplication?(object)
#endif
            // The managed result, not the prospective map, is the committed
            // truth. Throw out of the enclosing Realm write so preservation
            // copies, target fields, accepted evidence and journal roll back.
            guard try BigSyncRecordFingerprint.fields(of: object) == merged else {
                throw BigSyncIncomingRepresentationError.actualValueMismatch(recordName: record.recordID.recordName)
            }
            // Keep the actual received fields as the server baseline.
            // A legacy marker carrying private context then journals one
            // clean replacement using that exact server tag.
            if BigSyncRecordLifecycle.scrubDeletedNote(object) {
                merged = try BigSyncRecordFingerprint.fields(of: object)
            }
        }
        let schemaSignature = try BigSyncCompiledRecordContract.compile(object)?.signature ?? ""
        let changedBase: Bool
        if BigSyncRecordLifecycle.isPhysicalDeletion(object) {
            changedBase = realm.object(ofType: BigSyncRecordBaseline.self,
                                      forPrimaryKey: record.recordID.recordName) != nil
            BigSyncRecordBaseline.invalidate(
                recordName: record.recordID.recordName,
                namespace: context.namespace,
                schemaSignature: schemaSignature,
                in: realm
            )
        } else {
            changedBase = BigSyncRecordBaseline.install(
                recordName: record.recordID.recordName, namespace: context.namespace,
                fields: remote, serverChangeTag: record.recordChangeTag,
                schemaSignature: schemaSignature,
                systemFields: try BigSyncRecordPayload.systemFields(of: record), in: realm
            )
        }
        // A validated semantic predecessor already belongs to the exact
        // pending extension generation. Its newly accepted comparison
        // revision fences older prepared receipts, so relabeling the sole
        // journal here would lose exact-generation ownership.
        if (pending && (changedBase || merged != local)
                && !preservesPendingMutationGeneration)
            || (!pending && merged != remote) {
            // A changed ancestor also invalidates older upload receipts even
            // when conflict selection retained every local payload field.
            try (object as? ChangeMetadataRecordable)?.journalCurrentValuePreservingChangeMetadata(at: Date())
        }
        try context.validate(in: realm)
        let changedModel = isNew || merged != local
        // Independently produced edits can converge on the same value. A
        // newly accepted inbound version then ends exclusive local ownership
        // even though observers need no model-change event. Redelivery and
        // upload acknowledgements already have an accepted baseline.
        if !preservesPendingMutationGeneration,
           changedModel || (changedBase && merged == remote) {
            BigSyncInboundReplacementFence.willReplace(record.recordID.recordName, in: realm)
        }
        return changedModel
    }

    @BigSyncBackgroundActor
    func preparedComparisonBase(for record: CKRecord, entityType: String,
                                        targetReadSnapshot: Realm? = nil) throws -> BigSyncPreparedRecordBase? {
        guard let context = recordRebaseContext,
              let realm = realmProvider?.targetReaderRealmPerSchemaName[entityType],
              let type = realmObjectClass(name: entityType),
              type is BigSyncRecordRebasePolicyProviding.Type,
              BigSyncRecordBaseline.isEnabled(in: realm),
              try recordRebasePolicy(for: type.init()) != .disabled else { return nil }
        let object = try decodedComparisonObject(record, type: type)
        let snapshot = targetReadSnapshot ?? committedRealmReadSnapshot(in: realm)
        let base = BigSyncRecordEvidenceStore(context: context, realm: snapshot)
            .comparisonBase(for: record.recordID.recordName)
        return .init(context: context,
                     revision: base?.revision,
                     fields: try BigSyncRecordFingerprint.fields(of: object),
                     schemaSignature: try BigSyncCompiledRecordContract.compile(object)?.signature ?? "")
    }

    /// An open transaction flag says nothing about the caller's ownership.
    /// Only the journal-consuming target writer selects the live-write mode;
    /// tracking acknowledgement and quarantine cleanup observe committed data.
    enum ComparisonReceiptReadBoundary {
        case committed
        case ownedTargetTransaction
    }

    @BigSyncBackgroundActor
    func comparisonReceiptIsCurrent(
        _ receipt: RealmSwiftAcceptedComparisonReceipt,
        recordName: String, in realm: Realm,
        readBoundary: ComparisonReceiptReadBoundary = .committed
    ) throws -> Bool {
        guard recordRebaseContext == receipt.context,
              BigSyncRecordBaseline.isEnabled(in: realm) else { return false }
        let receiptCancellationGeneration = cancellationGeneration
        let provider = realmProvider
        func validateOwner() throws {
            try Task.checkCancellation()
            guard !cancelSync,
                  cancellationGeneration == receiptCancellationGeneration,
                  recordRebaseContext == receipt.context,
                  realmProvider === provider else { throw CancellationError() }
        }
        try validateOwner()
        // Resolve model-owned contract code before sampling live target rows.
        // A custom model initializer/contract can synchronously change state;
        // the final predicate must inspect the value after that callout.
        let expectedSignature: String?
        if let typeName = recordName.split(separator: ".", maxSplits: 1).first.map(String.init),
           let type = realmObjectClass(name: typeName) {
            expectedSignature = try BigSyncCompiledRecordContract.compile(type.init())?.signature
        } else {
            expectedSignature = nil
        }
        try validateOwner()
        switch readBoundary {
        case .committed:
            guard let identity = try BigSyncMutationTrackingRegistry
                .currentMutationJournalIdentity(in: realm),
                  !identity.installationIdentifier.isEmpty,
                  identity.replicaBindingGenerationIdentifier
                    == receipt.context.binding else {
                throw CancellationError()
            }
        case .ownedTargetTransaction:
            precondition(realm.isInWriteTransaction && !realm.isFrozen)
            try receipt.context.validate(in: realm)
        }
#if DEBUG
        try _testAfterComparisonReceiptIdentityValidation?()
#endif
        // Snapshot refresh and the registry's caller-supplied identity provider
        // can revoke/recreate this attempt synchronously, without any await.
        try validateOwner()
        // Callouts can commit a successor baseline without replacing this
        // adapter's owner. Sample committed rows after those callouts. An
        // explicitly frozen input remains pinned to its caller's selected cut.
        let evidence: Realm
        switch readBoundary {
        case .committed:
            evidence = committedRealmReadSnapshot(in: realm)
        case .ownedTargetTransaction:
            precondition(realm.isInWriteTransaction && !realm.isFrozen)
            evidence = realm
        }
        try validateOwner()
        guard let current = evidence.object(
            ofType: BigSyncRecordBaseline.self, forPrimaryKey: recordName
        ), !current.isComparisonInvalidated,
           current.namespace == receipt.context.namespace,
           current.revision == receipt.revision else { return false }
        return expectedSignature == nil || expectedSignature == current.schemaSignature
    }

#if DEBUG
    /// Exercises the actual receipt boundary without exposing its private
    /// admitted-receipt type or manufacturing a transport acknowledgement.
    @BigSyncBackgroundActor
    func _test_comparisonReceiptIsCurrent(
        context: BigSyncRecordRebaseContext, revision: String,
        recordName: String, in realm: Realm,
        ownsTargetTransaction: Bool = false
    ) throws -> Bool {
        try comparisonReceiptIsCurrent(
            .init(context: context, revision: revision),
            recordName: recordName, in: realm,
            readBoundary: ownsTargetTransaction ? .ownedTargetTransaction : .committed
        )
    }
#endif

    @BigSyncBackgroundActor
    public func didUpload(savedRecords: [CKRecord], matchingPreparedUploads prepared: [PreparedRecordUpload]) async throws {
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        // Validate the complete response before any target/tracking mutation.
        // Name alone is not identity: zone and record type must also match.
        var preparedByID = [CKRecord.ID: PreparedRecordUpload]()
        for item in prepared {
            guard item.record.recordID.zoneID == recordZoneID,
                  preparedByID.updateValue(item, forKey: item.record.recordID) == nil else {
                throw BigSyncRecordRebaseError.inconsistentReceipt(item.record.recordID.recordName)
            }
        }
        var seen = Set<CKRecord.ID>()
        var generations = [String: String]()
        var admittedRecords = [CKRecord]()
        var accepted = [String: RealmSwiftAcceptedComparisonReceipt]()
        typealias ReceiptItem = (saved: CKRecord, type: Object.Type, proof: BigSyncPreparedRecordBase, installedSignature: String)
        var groups = [String: (realm: Realm, items: [ReceiptItem])]()
        for saved in savedRecords {
            guard seen.insert(saved.recordID).inserted,
                  let item = preparedByID[saved.recordID],
                  item.record.recordType == saved.recordType else {
                throw BigSyncRecordRebaseError.inconsistentReceipt(saved.recordID.recordName)
            }
            guard let proof = item.comparisonBase else {
                // Only genuinely non-comparison records use the old path.
                // A missing proof on an enabled model is not opt-out consent.
                if let realm = realmProvider?.targetReaderRealmPerSchemaName[saved.recordType],
                   BigSyncRecordBaseline.isEnabled(in: realm), recordRebaseContext != nil,
                   let type = realmObjectClass(name: saved.recordType),
                   try recordRebasePolicy(for: type.init()) != .disabled {
                    throw BigSyncRecordRebaseError.inconsistentReceipt(saved.recordID.recordName)
                }
                generations[saved.recordID.recordName] = item.generation
                admittedRecords.append(saved)
                continue
            }
            // A superseded binding's receipt has no authority in this adapter.
            // In particular it must not be passed to the legacy fallback.
            guard proof.context == recordRebaseContext else { continue }
            guard let realm = realmProvider?.targetReaderRealmPerSchemaName[saved.recordType],
                  let type = realmObjectClass(name: saved.recordType),
                  BigSyncRecordBaseline.isEnabled(in: realm) else {
                throw BigSyncRecordRebaseError.inconsistentReceipt(saved.recordID.recordName)
            }
            let decoded = try decodedComparisonObject(saved, type: type)
            let savedFields = try BigSyncRecordFingerprint.fields(of: decoded)
            let compiled = try BigSyncCompiledRecordContract.compile(decoded)
            let signatureMatches = compiled?.acceptsBaselineSignature(proof.schemaSignature)
                ?? proof.schemaSignature.isEmpty
            guard savedFields == proof.fields, signatureMatches else {
                throw BigSyncRecordRebaseError.inconsistentReceipt(saved.recordID.recordName)
            }
            let installedSignature = compiled?.signature ?? proof.schemaSignature
            let key = BigSyncRealmConfiguration.facts(for: realm).identity
            groups[key, default: (realm, [])].items.append((saved, type, proof, installedSignature))
        }
        let retainedDeletionCleanup = try prepareRetainedDeletionQuarantineCleanup(
            savedRecords: savedRecords, preparedByID: preparedByID
        )
        for key in groups.keys.sorted() {
            guard let group = groups[key] else { continue }
            let realm = group.realm
            for chunk in group.items.chunks(ofCount: 500) {
                try await writeTargetRealmPreservingEvidenceCache(realm) {
                    try validateOwner()
                    for item in chunk {
                        try Task.checkCancellation()
                        let proof = item.proof, saved = item.saved
                        let name = saved.recordID.recordName
                        guard !cancelSync, recordRebaseContext == proof.context else { throw CancellationError() }
                        try proof.context.validate(in: realm)
                        try validateOwner()
                        let base = BigSyncRecordEvidenceStore(context: proof.context, realm: realm)
                            .comparisonBase(for: name)
                        // Resume the exact accepted receipt if the target base
                        // committed before tracking acknowledgement. Tag and
                        // payload must both match; a newer base is not a match.
                        let alreadyInstalled = try base?.isComparisonInvalidated == false
                            && base?.checkedFieldDigests() == proof.fields
                            && base?.schemaSignature == item.installedSignature
                            && base?.serverChangeTag == saved.recordChangeTag
                            && (!(item.type is BigSyncRecordContractProviding.Type)
                                || (proof.submissionIdentity != nil && base?.revision == proof.submissionIdentity))
                        guard base?.revision == proof.revision || alreadyInstalled,
                              let id = getObjectIdentifier(recordName: name, entityType: item.type.className()),
                              let object = realm.object(ofType: item.type, forPrimaryKey: id),
                              !BigSyncRecordLifecycle.isPhysicalDeletion(object) else { continue }
                        let pending = realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name)
                        guard let pending, pendingMutationIsEligibleForActiveTransport(pending) else { continue }
                        // An authored note deletion revoked this live candidate.
                        // A late reply cannot invalidate a replacement marker
                        // or re-establish a receipt for the retired submission.
                        if BigSyncRecordLifecycle.usesVersionedNoteDeletion(item.type),
                           (object as? SoftDeletable)?.isDeleted == true,
                           saved["isDeleted"] as? Bool != true,
                           try matchingSubmission(recordName: name, context: proof.context, in: realm)?.checkedCandidateIdentity()
                                != proof.submissionIdentity { continue }
                        BigSyncRecordBaseline.install(recordName: name, namespace: proof.context.namespace,
                            fields: proof.fields, serverChangeTag: saved.recordChangeTag,
                            schemaSignature: item.installedSignature,
                            systemFields: try BigSyncRecordPayload.systemFields(of: saved),
                            acceptedRevision: proof.submissionIdentity, in: realm)
                        guard let current = realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name) else {
                            throw BigSyncRecordRebaseError.inconsistentReceipt(name)
                        }
                        if let submitted = matchingSubmission(recordName: name, context: proof.context, in: realm),
                           submitted.generation == preparedByID[saved.recordID]?.generation,
                           submitted.schemaSignature == proof.schemaSignature,
                           submitted.comparisonRevision == proof.revision {
                            let digests = try submitted.checkedFieldDigests()
                            if digests == proof.fields,
                               submitted.identity(payload: submitted.payload, fields: digests) == proof.submissionIdentity {
                                realm.delete(submitted)
                            }
                        }
                        accepted[name] = .init(context: proof.context, revision: current.revision)
                        generations[name] = preparedByID[saved.recordID]?.generation
                        admittedRecords.append(saved)
                    }
                    try validateOwner()
                }
#if DEBUG
                try await _testAfterUploadComparisonWrite?()
#endif
                try validateOwner()
            }
        }
        try validateOwner()
        // Acknowledgement and its bound quarantine cleanup commit together.
        // Spent uploads cannot replay cleanup against a later server deletion.
        try await acknowledgeUploadReceipts(
            savedRecords: admittedRecords, matchingGenerations: generations,
            comparisonReceipts: accepted,
            retainedDeletionCleanup: retainedDeletionCleanup
        )
        try validateOwner()
    }

}

extension RealmSwiftAdapter {
    private static func isRetainedPhysicalDeletionQuarantine(
        _ quarantine: BigSyncInboundSemanticQuarantine
    ) -> Bool {
        quarantine.eventKind == "deletion"
            && quarantine.validationCode == "retained-record-physically-deleted"
            && quarantine.semanticScopeIdentifier
                == "retained-physical-deletion:" + quarantine.recordName
    }

    /// Detached observation of the quarantine selected before this cleanup
    /// waits. Re-observation or page rebinding is not the same cleanup input,
    /// even when the deterministic lineage ID is reused.
    struct RetainedDeletionQuarantineObservation: Equatable, Sendable {
        let lineageID: String
        let recordName: String
        let entityType: String
        let importRunIdentifier: String
        let receivedRecordDigestHex: String
        let changeFeedEpoch: Int
        let committedPageSequence: Int64
        let committedPageReceiptID: String
        let committedPageOutcomeDigestHex: String
        let detectedAt: Date

        init(_ quarantine: BigSyncInboundSemanticQuarantine) {
            lineageID = quarantine.lineageID
            recordName = quarantine.recordName
            entityType = quarantine.entityType
            importRunIdentifier = quarantine.importRunIdentifier
            receivedRecordDigestHex = quarantine.receivedRecordDigestHex
            changeFeedEpoch = quarantine.changeFeedEpoch
            committedPageSequence = quarantine.committedPageSequence
            committedPageReceiptID = quarantine.committedPageReceiptID
            committedPageOutcomeDigestHex = quarantine.committedPageOutcomeDigestHex
            detectedAt = quarantine.detectedAt
        }
    }

    struct RetainedDeletionUploadReceipt {
        let recordID: CKRecord.ID
        let recordType: String
        let changeTag: String?
    }

    /// No managed Realm value crosses tracking admission. This observation is
    /// local to an acknowledgement, not persisted as another recovery queue.
    struct RetainedDeletionQuarantineCleanup {
        let context: BigSyncRecordRebaseContext
        let cancellationGeneration: UInt64
        let provider: RealmProvider
        let receipts: [String: RetainedDeletionUploadReceipt]
        let candidates: [RetainedDeletionQuarantineObservation]

        func matches(_ quarantine: BigSyncInboundSemanticQuarantine) -> Bool {
            Self.matches(quarantine, receipts: receipts)
        }

        static func matches(
            _ quarantine: BigSyncInboundSemanticQuarantine,
            receipts: [String: RetainedDeletionUploadReceipt]
        ) -> Bool {
            guard RealmSwiftAdapter.isRetainedPhysicalDeletionQuarantine(quarantine),
                  let saved = receipts[quarantine.recordName],
                  saved.recordType == quarantine.entityType,
                  let tag = saved.changeTag, !tag.isEmpty else { return false }
            return true
        }
    }

    /// An observation made before the transport can submit this prepared value.
    /// No persisted marker, live Realm, mutable CKRecord or renewal is retained.
    struct RetainedDeletionQuarantineEvidence: Sendable {
        let issuerID: UUID
        let providerID: ObjectIdentifier
        let context: BigSyncRecordRebaseContext
        let cancellationGeneration: UInt64
        let recordID: CKRecord.ID
        let recordType: String
        let generation: String
        let submissionIdentity: String?
        let candidates: [RetainedDeletionQuarantineObservation]
    }

    struct RetainedDeletionQuarantineNeedsFreshPreparation: Error, Sendable {
        let recordNames: [String]
    }

    /// Called once at the existing preparedRecordsToUpload return boundary.
    /// A retry must obtain a fresh preparation, not attach newer quarantine
    /// evidence to a previously submitted upload after receiving its reply.
    @BigSyncBackgroundActor
    func attachingRetainedDeletionQuarantineEvidence(
        to prepared: [PreparedRecordUpload]
    ) throws -> [PreparedRecordUpload] {
        guard !prepared.isEmpty,
              let context = recordRebaseContext,
              let provider = realmProvider,
              let tracking = provider.persistenceRealm else { return prepared }
        let generation = cancellationGeneration
        let issuer = acknowledgementIssuerID
        func validateOwner() throws {
            try Task.checkCancellation()
            guard !cancelSync, cancellationGeneration == generation,
                  acknowledgementIssuerID == issuer, recordRebaseContext == context,
                  activeAccountScopeIdentifier == context.account,
                  realmProvider === provider else { throw CancellationError() }
        }
        try validateOwner()
        let retainedNames = Set(prepared.compactMap { item -> String? in
            guard item.generation != nil,
                  item.record.recordID.zoneID == recordZoneID,
                  let type = realmObjectClass(name: item.record.recordType),
                  BigSyncRecordLifecycle.retainsTombstone(type) else { return nil }
            return item.record.recordID.recordName
        })
        guard !retainedNames.isEmpty else { return prepared }
        let snapshot = committedRealmReadSnapshot(in: tracking)
        var observations = [String: [RetainedDeletionQuarantineObservation]]()
        for quarantine in activeInboundSemanticQuarantines(
            accountScopeIdentifier: context.account, in: snapshot
        ) where retainedNames.contains(quarantine.recordName)
            && Self.isRetainedPhysicalDeletionQuarantine(quarantine) {
            observations[quarantine.recordName, default: []].append(.init(quarantine))
        }
        try validateOwner()
        return prepared.map { item in
            guard retainedNames.contains(item.record.recordID.recordName),
                  let sentGeneration = item.generation else { return item }
            let evidence = RetainedDeletionQuarantineEvidence(
                issuerID: issuer, providerID: ObjectIdentifier(provider),
                context: context, cancellationGeneration: generation,
                recordID: item.record.recordID, recordType: item.record.recordType,
                generation: sentGeneration,
                submissionIdentity: item.comparisonBase?.submissionIdentity,
                candidates: observations[item.record.recordID.recordName] ?? []
            )
            return PreparedRecordUpload(
                record: item.record, generation: item.generation,
                comparisonBase: item.comparisonBase,
                requiresAcceptanceCheck: item.requiresAcceptanceCheck,
                retainedDeletionQuarantineEvidence: evidence
            )
        }
    }

    @BigSyncBackgroundActor
    private func prepareRetainedDeletionQuarantineCleanup(
        savedRecords: [CKRecord],
        preparedByID: [CKRecord.ID: PreparedRecordUpload]
    ) throws -> RetainedDeletionQuarantineCleanup? {
        guard !savedRecords.isEmpty,
              let context = recordRebaseContext,
              let provider = realmProvider else { return nil }
        let generation = cancellationGeneration
        var receipts = [String: RetainedDeletionUploadReceipt]()
        var candidates = [RetainedDeletionQuarantineObservation]()
        for saved in savedRecords {
            guard let item = preparedByID[saved.recordID],
                  saved.recordType == item.record.recordType,
                  let type = realmObjectClass(name: saved.recordType),
                  BigSyncRecordLifecycle.retainsTombstone(type) else { continue }
            receipts[saved.recordID.recordName] = RetainedDeletionUploadReceipt(
                recordID: saved.recordID, recordType: saved.recordType,
                changeTag: saved.recordChangeTag
            )
            // An unannotated public/legacy value can acknowledge ordinary work,
            // but cannot invent permission to remove current quarantine. The
            // same-transaction outstanding-evidence check keeps its retry input.
            guard let evidence = item.retainedDeletionQuarantineEvidence else { continue }
            guard evidence.issuerID == acknowledgementIssuerID,
                  evidence.providerID == ObjectIdentifier(provider),
                  evidence.context == context,
                  evidence.cancellationGeneration == generation,
                  evidence.recordID == saved.recordID,
                  evidence.recordType == saved.recordType,
                  evidence.generation == item.generation,
                  evidence.submissionIdentity == item.comparisonBase?.submissionIdentity else {
                throw CancellationError()
            }
            candidates.append(contentsOf: evidence.candidates)
        }
        try Task.checkCancellation()
        guard !cancelSync, cancellationGeneration == generation,
              realmProvider === provider, recordRebaseContext == context,
              activeAccountScopeIdentifier == context.account else { throw CancellationError() }
        guard !receipts.isEmpty else { return nil }
        return .init(context: context, cancellationGeneration: generation,
                     provider: provider, receipts: receipts, candidates: candidates)
    }

    /// Unsettled deletion evidence must not lose the generation that can drive
    /// a genuine restoring upload. Throw inside the existing tracking write:
    /// acknowledgement and any partial quarantine cleanup roll back together.
    @BigSyncBackgroundActor
    func requireRetainedDeletionQuarantinesSettled(
        acknowledgedEntityTypes: [String: String],
        in tracking: Realm
    ) throws {
        precondition(tracking.isInWriteTransaction)
        let outstanding = Set(activeInboundSemanticQuarantines(
            accountScopeIdentifier: activeAccountScopeIdentifier, in: tracking
        ).filter { quarantine in
            acknowledgedEntityTypes[quarantine.recordName] == quarantine.entityType
                && Self.isRetainedPhysicalDeletionQuarantine(quarantine)
        }.map(\.recordName))
        guard outstanding.isEmpty else {
            throw RetainedDeletionQuarantineNeedsFreshPreparation(recordNames: outstanding.sorted())
        }
    }

    /// The tracking acknowledgement and its quarantine retirement commit
    /// together. A failure rolls back both, leaving the sent journal intact
    /// for the existing retry path. An old receipt is never replayed later
    /// against newly observed quarantine evidence merely because its tag matches.
    @BigSyncBackgroundActor
    func retireAcceptedRetainedDeletionQuarantines(
        _ cleanup: RetainedDeletionQuarantineCleanup,
        acknowledgedGenerations: [String: String],
        comparisonReceipts: [String: RealmSwiftAcceptedComparisonReceipt],
        in tracking: Realm
    ) throws {
        precondition(tracking.isInWriteTransaction)
        let context = cleanup.context
        let provider = cleanup.provider
        func validateCleanupOwner() throws {
            try Task.checkCancellation()
            guard !cancelSync,
                  cancellationGeneration == cleanup.cancellationGeneration,
                  recordRebaseContext == context,
                  activeAccountScopeIdentifier == context.account,
                  realmProvider === provider else { throw CancellationError() }
        }
        try validateCleanupOwner()
        let candidates = cleanup.candidates.filter {
            acknowledgedGenerations[$0.recordName] != nil
        }
        guard !candidates.isEmpty else { return }
        // Model contracts and journal identity providers are caller-owned
        // code. They can commit a successor without replacing this adapter's
        // owner or comparison revision. Finish those callouts before freezing
        // the target value/journal used to authorize quarantine retirement.
        var validatedRecords = [String: (type: Object.Type, objectID: Any)]()
        for name in Set(candidates.map(\.recordName)) {
            guard let saved = cleanup.receipts[name],
                  let type = realmObjectClass(name: saved.recordType),
                  BigSyncRecordLifecycle.retainsTombstone(type),
                  let objectID = getObjectIdentifier(recordName: name, entityType: saved.recordType),
                  let target = provider.targetReaderRealmPerSchemaName[saved.recordType] else { continue }
            if type is BigSyncRecordContractProviding.Type {
                guard BigSyncRecordBaseline.isEnabled(in: target),
                      let comparison = comparisonReceipts[name],
                      comparison.context == context,
                      try comparisonReceiptIsCurrent(comparison, recordName: name, in: target) else { continue }
            }
            validatedRecords[name] = (type, objectID)
        }
        try validateCleanupOwner()
        // Select committed target views after the identity/model callouts.
        // Each original Realm is frozen once, so aliases share one version.
        // These are per-file reads, not a cross-file atomic transaction.
        var snapshotsByRealm = [ObjectIdentifier: Realm]()
        var targets = [String: Realm]()
        for entityType in Set(candidates.map(\.entityType)) {
            guard let target = provider.targetReaderRealmPerSchemaName[entityType] else { continue }
            let identity = ObjectIdentifier(ObjectiveCSupport.convert(object: target))
            if snapshotsByRealm[identity] == nil {
                snapshotsByRealm[identity] = committedRealmReadSnapshot(in: target)
            }
            targets[entityType] = snapshotsByRealm[identity]
        }
        // Refresh and registry/model callbacks must not let a cancelled
        // attempt borrow a resumed run with identical namespace strings.
        try validateCleanupOwner()
        // Only non-callout predicates run against these final committed cuts.
        var eligibleRecordNames = Set<String>()
        for name in Set(candidates.map(\.recordName)) {
            guard let sentGeneration = acknowledgedGenerations[name],
                  let saved = cleanup.receipts[name],
                  let validated = validatedRecords[name],
                  let target = targets[saved.recordType],
                  let object = target.object(ofType: validated.type, forPrimaryKey: validated.objectID),
                  objectIsEligibleForActiveAccount(object, entityType: saved.recordType),
                  BigSyncRecordLifecycle.retainsTombstone(validated.type) else { continue }

            // Journal consumption follows this tracking commit. The sent
            // generation is allowed; a successor must retain its evidence,
            // even before forwarding has updated the tracking cache.
            if target.schema.objectSchema.contains(where: {
                $0.className == BigSyncPendingMutation.className()
            }), let pending = target.object(ofType: BigSyncPendingMutation.self,
                                            forPrimaryKey: name),
               (pending.generation != sentGeneration
                || !pendingMutationIsEligibleForActiveTransport(pending)) { continue }
            if validated.type is BigSyncRecordContractProviding.Type {
                guard BigSyncRecordBaseline.isEnabled(in: target),
                      let comparison = comparisonReceipts[name],
                      comparison.context == context,
                      let base = target.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name),
                      !base.isComparisonInvalidated,
                      base.namespace == context.namespace,
                      base.revision == comparison.revision,
                      base.serverChangeTag == saved.changeTag else { continue }
            }
            eligibleRecordNames.insert(name)
        }
        try validateCleanupOwner()
        let activeLineages = Set(activeInboundSemanticQuarantines(
            accountScopeIdentifier: context.account, in: tracking
        ).map(\.lineageID))
        var lineageIDs = [String]()
        for candidate in candidates where eligibleRecordNames.contains(candidate.recordName) {
            guard activeLineages.contains(candidate.lineageID),
                  let quarantine = tracking.object(
                    ofType: BigSyncInboundSemanticQuarantine.self,
                    forPrimaryKey: candidate.lineageID
                  ), RetainedDeletionQuarantineObservation(quarantine) == candidate,
                  cleanup.matches(quarantine),
                  let saved = cleanup.receipts[candidate.recordName],
                  let entity = tracking.object(
                    ofType: SyncedEntity.self, forPrimaryKey: candidate.recordName
                  ), entity.entityType == candidate.entityType,
                     entity.entityState == .synced, entity.pendingGeneration == nil,
                     let cached = getRecord(for: entity),
                     cached.recordID == saved.recordID,
                     cached.recordType == saved.recordType,
                     cached.recordChangeTag == saved.changeTag else { continue }
            lineageIDs.append(candidate.lineageID)
        }
        try validateCleanupOwner()
        let receiptIDs = try Self.retireQuarantines(lineageIDs, in: tracking)
        Self.removeUnreferencedPageReceipts(receiptIDs, in: tracking)
        // Preserve the current implementation's final precommit owner check.
        // This remains inside the independently owned tracking transaction.
        try validateCleanupOwner()
    }
}


// MARK: Bounded submitted-value evidence and explicit conflict resolution
extension RealmSwiftAdapter {
    func matchingSubmission(recordName: String, context: BigSyncRecordRebaseContext,
                                    in realm: Realm) -> BigSyncRecordSubmission? {
        BigSyncRecordEvidenceStore(context: context, realm: realm).submission(recordName: recordName)
    }

    private func preserveUnbasedConflict(
        record: CKRecord, object: Object, generation: String, revision: String?,
        signature: String, context: BigSyncRecordRebaseContext, in realm: Realm,
        replacingID: String? = nil
    ) throws -> String {
        try BigSyncRecordEvidenceStore(context: context, realm: realm).preserveConflict(
            record: record, object: object, generation: generation,
            revision: revision, signature: signature,
            incomingFields: BigSyncRecordFingerprint.fields(of: decodedComparisonObject(record, type: type(of: object))),
            replacingID: replacingID)
    }

    private func preserveConflictingTextIfNeeded(
        object: Object, remoteObject: Object, record: CKRecord,
        base: [String: Data], local: [String: Data], remote: [String: Data],
        selected: Set<String>, contract: BigSyncCompiledRecordContract,
        context: BigSyncRecordRebaseContext, in realm: Realm
    ) throws -> Bool {
        let fields = contract.declaration.preserveConflictingFields.filter {
            local[$0] != base[$0] && remote[$0] != base[$0] && local[$0] != remote[$0]
        }
        guard !fields.isEmpty else { return false }
        var copied = false
        let store = BigSyncRecordEvidenceStore(context: context, realm: realm)
        let locallyLosing = Set(fields.filter { selected.contains($0) })
        let remotelyLosing = Set(fields).subtracting(locallyLosing)
        if !locallyLosing.isEmpty {
            copied = try store.preserveNoteCopy(losingObject: object, record: record, fieldNames: locallyLosing)
        }
        if !remotelyLosing.isEmpty {
            copied = try store.preserveNoteCopy(losingObject: remoteObject, record: record, fieldNames: remotelyLosing) || copied
        }
        return copied
    }

    @BigSyncBackgroundActor
    func recordIsBlocked(_ recordName: String, entityType: String,
                                 targetReadSnapshot: Realm? = nil) -> Bool {
        guard let context = recordRebaseContext,
              let realm = realmProvider?.targetReaderRealmPerSchemaName[entityType] else { return false }
        return BigSyncRecordEvidenceStore(context: context,
            realm: targetReadSnapshot ?? realm).isBlocked(recordName: recordName)
    }

    /// An explicit user decision, bound to the archived conflict and current
    /// journal generation. The observed incoming state becomes the accepted
    /// base for either choice; choosing local never fabricates a server base.
    @BigSyncBackgroundActor
    /// Application callers supply their captured account-lease validator.
    /// It is checked at entry and again inside the final target transaction,
    /// after any Realm write wait. Adapter namespace/generation checks remain
    /// independent; this callback must not suspend or acquire a session lock.
    public func resolveRecordConflict(
        id: String, expectedGeneration: String, choice: BigSyncRecordConflictChoice,
        reviewedSnapshot: BigSyncRecordConflictSnapshot? = nil,
        validateAuthority: @escaping @BigSyncBackgroundActor @Sendable () throws -> Void = {}
    ) async throws {
        let validateOwner = operationOwnerValidator()
        let validateConflictAuthority: @BigSyncBackgroundActor @Sendable () throws -> Void = {
            try validateOwner()
            try validateAuthority()
            try validateOwner()
        }
        try validateConflictAuthority()
        guard let context = recordRebaseContext else { throw CancellationError() }
        for realm in realmProvider?.targetReaderRealms ?? [] {
            guard let selected = committedConflictArchive(id, namespace: context.namespace, in: realm)
            else { continue }
            try validateConflictAuthority()
            let name = selected.name, typeName = selected.entity
            // Keep the archived bytes inline, as for conflict review. An import
            // can clear upload files while this decision waits for its writer.
            let incoming = try selected.incomingRecord(zone: recordZoneID, reviewedSnapshot: reviewedSnapshot)
#if DEBUG
            try await _testBeforeRecordConflictDecisionWrite?()
#endif
            try await writeTargetRealmPreservingEvidenceCache(realm) {
                try validateConflictAuthority()
                try context.validate(in: realm)
                guard recordRebaseContext == context,
                      let conflict = realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: id),
                      selected.matches(conflict),
                      BigSyncConflictReview.current(in: realm, namespace: context.namespace, name: name)?.id == id,
                      conflict.generation == expectedGeneration,
                      let pending = realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name),
                      pending.generation == expectedGeneration, pendingMutationIsEligibleForActiveTransport(pending),
                      let type = realmObjectClass(name: typeName),
                      let objectID = getObjectIdentifier(recordName: name, entityType: typeName),
                      let object = realm.object(ofType: type, forPrimaryKey: objectID),
                      let contract = try BigSyncCompiledRecordContract.compile(object),
                      contract.acceptsBaselineSignature(conflict.schemaSignature),
                      (realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name)
                        .flatMap { ($0.namespace == context.namespace || ($0.isComparisonInvalidated && $0.namespace.isEmpty)) ? $0.revision : nil })
                        == conflict.comparisonRevision else {
                    throw BigSyncRecordContractError.staleConflict
                }
                try (type as? BigSyncInboundSemanticRecordValidating.Type)?.validateInboundSemanticRecord(incoming)
                try (type as? BigSyncInboundSemanticReplacementValidating.Type)?
                    .validateInboundSemanticReplacement(incoming, existingObject: object)
                // Only the current scalar lifetime participates in this check.
                // Avoid rebuilding every collection and attachment in the write.
                if case let .lifetimeBundle(field, _) = contract.declaration.policy {
                    let value = object[field]
                    let lifetime = (value as? UUID)?.uuidString ?? (value as? String)
                    let required = try requiredLifecycleChoice(lifetimes: (lifetime, incoming[field] as? String))
                    if let required, required != choice { throw BigSyncRecordContractError.staleConflict }
                }
                let local = try BigSyncRecordFingerprint.fields(of: object)
                let decoded = try decodedComparisonObject(incoming, type: type)
                let remote = try BigSyncRecordFingerprint.fields(of: decoded)
                _ = try applyComparisonFields(choice == .useIncoming ? Set(remote.keys) : [],
                    record: incoming, decoded: decoded, object: object, isNew: false, objectIdentifier: objectID,
                    local: local, remote: remote, pending: true, context: context, in: realm)
                for sibling in realm.objects(BigSyncRecordConflict.self).where({
                    $0.namespace == context.namespace && $0.recordName == name && !$0.isResolved
                }) { sibling.isResolved = true }
                if let submission = matchingSubmission(recordName: name, context: context, in: realm) {
                    realm.delete(submission)
                }
                // Account notifications revoke the caller's lease synchronously,
                // before actor-isolated adapter identity catches up. Reject that
                // revocation while this complete decision can still roll back.
                try validateConflictAuthority()
            }
            try validateConflictAuthority()
            // A crash here keeps the target decision durable. The next normal
            // import/own echo retires page quarantine; no cursor is fabricated.
            let pending = pendingMutationSnapshots(for: [name], in: realm)
            try validateConflictAuthority()
            try await forwardPendingMutations(pending, in: realm)
            try validateConflictAuthority()
            try await retireResolvedRecordConflictQuarantines(validateAuthority: validateConflictAuthority)
            try validateConflictAuthority()
            return
        }
        throw BigSyncRecordContractError.staleConflict
    }
}

extension RealmSwiftAdapter: CurrentMutationValidatingAdapter {
    /// Resolve model-owned policies for the whole batch before pinning any
    /// final read. A later getter may synchronously revoke an earlier note.
    func uploadLifecycles(_ prepared: [PreparedRecordUpload])
        -> [String: (retained: Bool, versioned: Bool)] {
        var policies = [String: (retained: Bool, versioned: Bool)]()
        for item in prepared where item.comparisonBase?.submissionIdentity != nil {
            let entity = item.record.recordType
            guard policies[entity] == nil, let type = realmObjectClass(name: entity) else { continue }
            policies[entity] = (BigSyncRecordLifecycle.retainsTombstone(type),
                                BigSyncRecordLifecycle.usesVersionedNoteDeletion(type))
        }
        return policies
    }

    /// Semantic validators and model accessors can commit on another queue.
    /// Refresh each distinct live handle once. A refresh that delivers change
    /// callbacks also advances the version, invalidating this batch.
    @BigSyncBackgroundActor
    private func validateTransportSnapshots(_ targets: [String: Realm], tracking: Realm?,
                                            recordName: String) throws {
        var checked = [ObjectIdentifier: Realm]()
        @BigSyncBackgroundActor
        func unchanged(_ snapshot: Realm, _ live: Realm?) -> Bool {
            guard let live else { return false }
            let identity = ObjectIdentifier(ObjectiveCSupport.convert(object: live))
            let current = checked[identity] ?? committedRealmReadSnapshot(in: live)
            checked[identity] = current
            // Realm shares frozen handles only for the same file and read version.
            return ObjectiveCSupport.convert(object: snapshot) === ObjectiveCSupport.convert(object: current)
        }
        if let tracking, !unchanged(tracking, realmProvider?.persistenceRealm) {
            throw RealmSwiftInboundTargetChangedError(recordName: recordName)
        }
        for (type, snapshot) in targets {
            guard unchanged(snapshot, realmProvider?.targetReaderRealmPerSchemaName[type]) else {
                throw RealmSwiftInboundTargetChangedError(recordName: recordName)
            }
        }
    }

    /// A newer live edit can still require reconciliation with an earlier
    /// uncertain save. A deletion revokes permission to transmit live text.
    @BigSyncBackgroundActor
    func stagedUploadIsCurrent(_ item: PreparedRecordUpload, snapshots: inout [String: Realm],
                                       lifecycle: (retained: Bool, versioned: Bool)) -> Bool {
        let entity = item.record.recordType
        guard let type = realmObjectClass(name: entity) else { return false }
        let name = item.record.recordID.recordName
        guard let context = recordRebaseContext, context == item.comparisonBase?.context,
              let target = realmProvider?.targetReaderRealmPerSchemaName[entity],
              let key = getObjectIdentifier(recordName: name, entityType: entity) else { return false }
        let snapshot = snapshots[entity] ?? committedRealmReadSnapshot(in: target)
        snapshots[entity] = snapshot
        // A newer edit can still need reconciliation of its predecessor.
        // Match the submitted generation to the prepared candidate, not to
        // the latest authored generation. An import or decision may have
        // retired the submission entirely while account validation waited.
        guard !recordIsBlocked(name, entityType: entity, targetReadSnapshot: snapshot),
              let mutation = snapshot.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name),
              mutation.entityType == entity,
              pendingMutationIsEligibleForActiveTransport(mutation),
              BigSyncRecordEvidenceStore(context: context, realm: snapshot)
                .comparisonBase(for: name)?.revision == item.comparisonBase?.revision,
              let submitted = matchingSubmission(recordName: name, context: context, in: snapshot),
              submitted.generation == item.generation,
              let expectedIdentity = item.comparisonBase?.submissionIdentity,
              submitted.candidateIdentity == expectedIdentity,
              let object = snapshot.object(ofType: type, forPrimaryKey: key),
              objectIsEligibleForActiveAccount(object, entityType: entity),
              lifecycle.retained || (object as? SoftDeletable)?.isDeleted != true else { return false }
        guard lifecycle.versioned else { return true }
        guard let note = object as? SoftDeletable else { return false }
        return note.isDeleted == (item.record["isDeleted"] as? Bool)
    }

    @BigSyncBackgroundActor
    func validateCurrentUploadTargets(_ prepared: [PreparedRecordUpload]) throws {
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        guard let first = prepared.first else { return }
        let policies = uploadLifecycles(prepared)
        var snapshots = [String: Realm]()
        guard let tracking = realmProvider?.persistenceRealm else { throw CancellationError() }
        let trackingSnapshot = committedRealmReadSnapshot(in: tracking)
        let blocked = identityQuarantinedRecordNames(in: trackingSnapshot)
        for item in prepared {
            let name = item.record.recordID.recordName
            let entity = item.record.recordType
            let changed = RealmSwiftInboundTargetChangedError(recordName: name)
            guard item.record.recordID.zoneID == recordZoneID, !blocked.contains(name) else { throw changed }
            if item.comparisonBase?.submissionIdentity != nil {
                // An uncertain save may still need its original generation.
                guard let policy = policies[entity],
                      stagedUploadIsCurrent(item, snapshots: &snapshots, lifecycle: policy) else { throw changed }
                continue
            }

            // Account validation suspended after serialization. A newer target
            // journal can already be durable while tracking still says "new".
            guard let row = trackingSnapshot.object(ofType: SyncedEntity.self, forPrimaryKey: name),
                  row.entityType == entity, row.pendingGeneration == item.generation,
                  row.entityState == .new || row.entityState == .changed,
                  trackingMutationIsEligibleForActiveTransport(row),
                  let model = realmObjectClass(name: entity),
                  let key = getObjectIdentifier(recordName: name, entityType: entity),
                  preparedMutationIsCurrentForPreparation(recordName: name, entityType: entity,
                      generation: item.generation, trackingReadSnapshot: trackingSnapshot,
                      targetReadSnapshots: &snapshots),
                  let target = snapshots[entity],
                  let object = target.object(ofType: model, forPrimaryKey: key),
                  objectIsEligibleForActiveAccount(object, entityType: entity),
                  !recordIsBlocked(name, entityType: entity, targetReadSnapshot: target)
            else { throw changed }
            if let soft = object as? SoftDeletable, soft.isDeleted {
                guard BigSyncRecordLifecycle.retainsTombstone(model),
                      item.record["isDeleted"] as? Bool == true else { throw changed }
            }
        }
        try validateTransportSnapshots(snapshots, tracking: trackingSnapshot, recordName: first.record.recordID.recordName)
        try validateOwner()
    }

    @BigSyncBackgroundActor
    func validateCurrentDeletionTargets(_ prepared: [PreparedRecordDeletion],
                                        admittedRecords: [CKRecord.ID: CKRecord]?) throws {
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        guard let first = prepared.first else { return }
        guard let provider = realmProvider, let tracking = provider.persistenceRealm else {
            throw CancellationError()
        }
        var checkedTypes = Set<String>()
        for item in prepared {
            // Identity providers are application code. Run before taking the
            // final committed snapshots, once per evidence-bearing type.
            guard let proof = item.evidence, checkedTypes.insert(proof.entityType).inserted else { continue }
            guard let target = provider.targetReaderRealmPerSchemaName[proof.entityType] else {
                throw CancellationError()
            }
            try validateRecordEvidenceCut(proof.cut, in: target)
        }
        try validateOwner()
        let snapshot = committedRealmReadSnapshot(in: tracking)
        let blocked = identityQuarantinedRecordNames(in: snapshot)
        var targets = [String: Realm]()
        for item in prepared {
            let name = item.recordID.recordName
            let changed = RealmSwiftInboundTargetChangedError(recordName: name)
            guard !blocked.contains(name), item.recordID.zoneID == recordZoneID,
                  let entity = snapshot.object(ofType: SyncedEntity.self, forPrimaryKey: name),
                  entity.entityState == .deletedLocally, let generation = item.generation else { throw changed }
            let type = entity.entityType
            guard isOwnedEntityType(type), let model = realmObjectClass(name: type),
                  !BigSyncRecordLifecycle.retainsTombstone(model),
                  let key = getObjectIdentifier(recordName: name, entityType: type),
                  preparedMutationIsCurrentForPreparation(recordName: name, entityType: type,
                      generation: generation, trackingReadSnapshot: snapshot, targetReadSnapshots: &targets),
                  let target = targets[type], syncedEntityIsEligibleForActiveAccount(entity, targetReadSnapshot: target)
            else { throw changed }
            let mutation = BigSyncRealmConfiguration.facts(for: target).hasJournal
                ? target.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name) : nil
            if let mutation {
                guard mutation.entityType == type, mutation.generation == generation,
                      pendingMutationIsEligibleForActiveTransport(mutation) else { throw changed }
            }
            let existing = target.object(ofType: model, forPrimaryKey: key)
            // An unscoped tracking-only disappearance legitimately has no
            // journal or object. A recreated live target always revokes it.
            if let existing, (existing as? SoftDeletable)?.isDeleted != true { throw changed }
            if let proof = item.evidence {
                let store = BigSyncRecordEvidenceStore(context: proof.cut.context, realm: target)
                guard proof.entityType == type, proof.recordID == item.recordID, mutation != nil,
                      proof.cut.context == recordRebaseContext, proof.cut.cancellationGeneration == cancellationGeneration,
                      !store.isBlocked(recordName: name),
                      store.comparisonBase(for: name)?.revision == proof.revision,
                      try store.submission(recordName: name)?.checkedCandidateIdentity() == proof.submissionIdentity
                else { throw changed }
            }
            guard let identityType = item.identityRecordType else { continue }
            guard identityType == type, let validator = model as? BigSyncInboundSemanticIdentityValidating.Type else {
                throw changed
            }
            // Allow saveChanges to quarantine missing identities individually.
            guard let admittedRecords else { continue }
            guard let existing, let mutation, pendingMutationTargetsDeletedObject(mutation, in: target),
                  let record = admittedRecords[item.recordID], record.recordType == type else { throw changed }
            try validator.validateInboundSemanticReplacement(record, existingObject: existing)
        }
        try validateTransportSnapshots(targets, tracking: snapshot, recordName: first.recordID.recordName)
        try validateOwner()
    }
}

extension RealmSwiftAdapter {
    func requireRecordEvidenceSchema(in realm: Realm, entityType: String) throws {
        guard BigSyncRealmConfiguration.facts(for: realm).hasCompleteEvidence else {
            throw BigSyncRecordContractError.missingEvidenceSchema(entityType)
        }
    }

    /// A durable target resolution is the authority for retiring its own
    /// quarantine. Replay finishes this tracking phase after a crash without
    /// claiming another inbound page or advancing any cursor.
    @BigSyncBackgroundActor
    @discardableResult
    func retireResolvedRecordConflictQuarantines(
        includeUnquarantinedArchives: Bool = false,
        validateAuthority: @BigSyncBackgroundActor @Sendable () throws -> Void = {}
    ) async throws -> Set<String> {
        guard let context = recordRebaseContext, let provider = realmProvider,
              let tracking = provider.persistenceRealm else { return [] }
        let cleanupCancellationGeneration = cancellationGeneration
        func validateCleanup() throws {
            try Task.checkCancellation()
            guard !cancelSync,
                  cancellationGeneration == cleanupCancellationGeneration,
                  recordRebaseContext == context,
                  activeAccountScopeIdentifier == context.account else {
                throw CancellationError()
            }
        }
        try validateCleanup()
        if !includeUnquarantinedArchives {
            let hasConflictQuarantine = activeInboundSemanticQuarantines(
                accountScopeIdentifier: context.account,
                in: committedRealmReadSnapshot(in: tracking)
            ).contains { $0.semanticScopeIdentifier?.hasPrefix("record-conflict:") == true }
            try validateAuthority()
            try validateCleanup()
            guard hasConflictQuarantine else { return [] }
        }
        let targetRealms = provider.targetReaderRealms ?? []
        let initialCommittedRealms = targetRealms.map { committedRealmReadSnapshot(in: $0) }
        var resolvedConflictIDs = Set<String>()
        var unresolvedRecordNames = Set<String>()
        for committedRealm in initialCommittedRealms {
            guard BigSyncRealmConfiguration.facts(for: committedRealm).hasConflicts else { continue }
            for row in committedRealm.objects(BigSyncRecordConflict.self).where({
                $0.namespace == context.namespace && !$0.isResolved && !$0.isPreservationReceipt
            }) {
                unresolvedRecordNames.insert(row.recordName)
            }
        }
        for committedRealm in initialCommittedRealms {
            guard BigSyncRealmConfiguration.facts(for: committedRealm).hasConflicts else { continue }
            for row in committedRealm.objects(BigSyncRecordConflict.self).where({
                $0.namespace == context.namespace
                    && $0.isResolved
                    && !$0.isPreservationReceipt
            }) where !unresolvedRecordNames.contains(row.recordName) {
                resolvedConflictIDs.insert(row.id)
            }
        }
        try validateCleanup()
        guard !resolvedConflictIDs.isEmpty else { return [] }
        var retiredConflictIDs = Set<String>()
        try await tracking.asyncWritePreservingOwnership {
            // Retiring quarantine/page evidence is a separate mutation from
            // the durable target decision. Its transaction wait can outlive
            // the UI account lease even when adapter namespace strings have
            // not yet changed. Reuse the caller's final-write authority here.
            try validateAuthority()
            try validateCleanup()

            // The target resolution is the authority for this cleanup. It can
            // change while the tracking writer waits, so resample committed
            // target state after admission rather than carrying managed rows or
            // trusting the earlier candidate set.
            let resampledCommittedRealms = targetRealms.map { committedRealmReadSnapshot(in: $0) }
            var stillResolved = Set<String>()
            var stillUnresolvedRecordNames = Set<String>()
            for committedRealm in resampledCommittedRealms {
                guard BigSyncRealmConfiguration.facts(for: committedRealm).hasConflicts else { continue }
                for row in committedRealm.objects(
                    BigSyncRecordConflict.self
                ).where({
                    $0.namespace == context.namespace
                        && !$0.isResolved
                        && !$0.isPreservationReceipt
                }) {
                    stillUnresolvedRecordNames.insert(row.recordName)
                }
            }
            for committedRealm in resampledCommittedRealms {
                guard BigSyncRealmConfiguration.facts(for: committedRealm).hasConflicts else { continue }
                for row in committedRealm.objects(
                    BigSyncRecordConflict.self
                ).where({
                    $0.namespace == context.namespace
                        && $0.isResolved
                        && !$0.isPreservationReceipt
                }) where resolvedConflictIDs.contains(row.id)
                    && !stillUnresolvedRecordNames.contains(row.recordName) {
                    stillResolved.insert(row.id)
                }
            }
            // The committed snapshot is evidence, not a replacement lease.
            // Refresh can deliver a callback that revokes the original owner.
            try validateAuthority()
            try validateCleanup()
            guard !stillResolved.isEmpty else { return }
            let resolvedScopes = Set(
                stillResolved.map { "record-conflict:" + $0 }
            )
            let quarantines = activeInboundSemanticQuarantines(
                accountScopeIdentifier: context.account,
                in: tracking
            ).filter { row in
                guard let scope = row.semanticScopeIdentifier else {
                    return false
                }
                return resolvedScopes.contains(scope)
                    && row.accountScopeIdentifier == context.account
                    && row.containerIdentifier
                        == self.activeContainerIdentifier
                    && row.databaseScopeRawValue
                        == self.activeDatabaseScopeRawValue
                    && row.zoneOwnerName == self.recordZoneID.ownerName
                    && row.zoneName == self.recordZoneID.zoneName
            }
            let receiptIDs = try Self.retireQuarantines(
                quarantines.map(\.lineageID),
                in: tracking
            )
            Self.removeUnreferencedPageReceipts(
                receiptIDs,
                in: tracking
            )
            try validateAuthority()
            try validateCleanup()
            retiredConflictIDs = stillResolved
        }
        // Only resolutions revalidated after tracking admission completed this
        // phase. A later resolution retains its archive for a later pass.
        return retiredConflictIDs
    }

    /// After additional local editing, make a new review snapshot. This does
    /// not resolve anything: the caller must display/confirm the fresh values.
    @BigSyncBackgroundActor
    public func refreshRecordConflict(
        _ conflictID: String,
        reviewedSnapshot: BigSyncRecordConflictSnapshot? = nil,
        validateAuthority: @escaping @BigSyncBackgroundActor @Sendable () throws -> Void = {}
    ) async throws {
        // Preserve setup authority while allowing legitimate provider creation.
        let validateSetupOwner = operationLifecycleValidator()
        try validateSetupOwner()
        try validateAuthority()
        try validateSetupOwner()
        try await ensureSetup()
        try validateSetupOwner()
        let validateOwner = operationOwnerValidator()
        let validateConflictAuthority: @BigSyncBackgroundActor @Sendable () throws -> Void = {
            try validateOwner()
            try validateAuthority()
            try validateOwner()
        }
        try validateOwner()
        guard let context = recordRebaseContext, let provider = realmProvider else {
            throw BigSyncRecordContractError.staleConflict
        }
        for realm in provider.targetReaderRealms ?? [] {
            guard let selected = committedConflictArchive(conflictID, namespace: context.namespace, in: realm)
            else { continue }
            try validateConflictAuthority()
            let name = selected.name, typeName = selected.entity
            let record = try selected.incomingRecord(zone: recordZoneID, reviewedSnapshot: reviewedSnapshot)
            try await writeTargetRealmPreservingEvidenceCache(realm) {
                try validateConflictAuthority()
                guard recordRebaseContext == context else { throw CancellationError() }
                try context.validate(in: realm)
                guard let previous = realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: conflictID),
                      selected.matches(previous),
                      BigSyncConflictReview.current(in: realm, namespace: context.namespace, name: name)?.id == conflictID,
                      let type = realmObjectClass(name: typeName),
                      let id = getObjectIdentifier(recordName: name, entityType: typeName),
                      let object = realm.object(ofType: type, forPrimaryKey: id),
                      let pending = realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name),
                      pendingMutationIsEligibleForActiveTransport(pending),
                      let contract = try BigSyncCompiledRecordContract.compile(object),
                      contract.acceptsBaselineSignature(previous.schemaSignature) else {
                    throw BigSyncRecordContractError.staleConflict
                }
                let nextID = try preserveUnbasedConflict(record: record, object: object,
                    generation: pending.generation,
                    revision: realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name)
                        .flatMap { ($0.namespace == context.namespace || ($0.isComparisonInvalidated && $0.namespace.isEmpty)) ? $0.revision : nil },
                    signature: contract.signature, context: context, in: realm, replacingID: conflictID)
                if nextID != conflictID { previous.isResolved = true }
#if DEBUG
                try _testAfterConflictRecoveryEvidenceMutation?()
#endif
                try validateConflictAuthority()
            }
            try validateConflictAuthority()
            // Old quarantine remains until an explicit record decision; no
            // successful publication may be inferred from refreshing a view.
            return
        }
        throw BigSyncRecordContractError.staleConflict
    }
}

public extension RealmSwiftAdapter {
    /// Explicit archive cleanup. Unresolved values are never evicted to make
    /// room, and no pending submission or mutation generation is touched.
    @BigSyncBackgroundActor
    func discardResolvedRecordConflictArchives(
        validateAuthority: @escaping @BigSyncBackgroundActor @Sendable () throws -> Void = {}
    ) async throws {
        let validateOwner = operationOwnerValidator()
        let validateConflictAuthority: @BigSyncBackgroundActor @Sendable () throws -> Void = {
            try validateOwner()
            try validateAuthority()
            try validateOwner()
        }
        try validateConflictAuthority()
        guard let context = recordRebaseContext else { throw CancellationError() }
        try validateOwner()
        let retiredConflictIDs = try await retireResolvedRecordConflictQuarantines(
            includeUnquarantinedArchives: true,
            validateAuthority: validateConflictAuthority)
        try validateConflictAuthority()
        guard !retiredConflictIDs.isEmpty else { return }
        for realm in realmProvider?.targetReaderRealms ?? [] {
            guard BigSyncRealmConfiguration.facts(for: realm).hasConflicts else { continue }
            try await writeTargetRealmPreservingEvidenceCache(realm) {
                try validateConflictAuthority()
                guard recordRebaseContext == context else { throw CancellationError() }
                try context.validate(in: realm)
                realm.delete(realm.objects(BigSyncRecordConflict.self)
                    .filter("id IN %@", Array(retiredConflictIDs)).where {
                        $0.namespace == context.namespace && $0.isResolved && !$0.isPreservationReceipt
                    })
#if DEBUG
                try _testAfterConflictRecoveryEvidenceMutation?()
#endif
                try validateConflictAuthority()
            }
            try validateConflictAuthority()
        }
    }
}


extension RealmSwiftAdapter {
    @BigSyncBackgroundActor
    func currentRecordEvidenceCut() throws -> BigSyncRecordEvidenceCut {
        try Task.checkCancellation()
        guard !cancelSync, let context = recordRebaseContext else { throw CancellationError() }
        return .init(context: context, cancellationGeneration: cancellationGeneration)
    }

    @BigSyncBackgroundActor
    func validateRecordEvidenceCut(_ cut: BigSyncRecordEvidenceCut, in realm: Realm) throws {
        try Task.checkCancellation()
        guard !cancelSync, cancellationGeneration == cut.cancellationGeneration,
              recordRebaseContext == cut.context else { throw CancellationError() }
        if realm.isInWriteTransaction {
            try cut.context.validate(in: realm)
        } else {
            guard let identity = try BigSyncMutationTrackingRegistry.currentMutationJournalIdentity(in: realm),
                  !identity.installationIdentifier.isEmpty,
                  identity.replicaBindingGenerationIdentifier == cut.context.binding else {
                throw CancellationError()
            }
        }
    }
}
