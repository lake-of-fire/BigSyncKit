//
//  RealmSwiftAdapter.swift
//  Pods
//
//  Created by Manuel Entrena on 29/08/2017.
//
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

enum BigSyncCloudKitRecordNameError: Error, Equatable, LocalizedError {
    case empty
    case nonASCII(String)
    case exceedsMaximumLength(actual: Int)
    case reservedPrefix

    var errorDescription: String? {
        switch self {
        case .empty:
            return "CloudKit record names must not be empty."
        case .nonASCII(let recordName):
            return "CloudKit record name contains non-ASCII characters: \(recordName)"
        case .exceedsMaximumLength(let actual):
            return "CloudKit record name is \(actual) characters; the maximum is 255."
        case .reservedPrefix:
            return "CloudKit record names must not start with an underscore."
        }
    }
}

/// A downloaded candidate became stale without a durable local generation to
/// replace it. The page must be replayed; this is not a semantic quarantine.
struct RealmSwiftInboundTargetChangedError: Error, Equatable, Sendable {
    let recordName: String
}

enum RealmSwiftAdapterError: Error, LocalizedError {
    case setupUnavailable
    case malformedRecordIdentifier(recordName: String, entityType: String)
    case duplicateTrackedEntityType(entityType: String)
    case missingChangeMetadataConformance(entityType: String)
    case systemFieldEncodingFailed(recordName: String)
    case accountScopeUnavailable(entityType: String)
    case accountScopeMismatch(
        entityType: String,
        expected: String,
        actual: String?
    )
    case unknownInboundEntityType(String)
    case malformedStringEncodedInteger(
        entityType: String,
        propertyName: String
    )
    case unsupportedUploadProperty(
        entityType: String,
        propertyName: String
    )

    var errorDescription: String? {
        switch self {
        case .setupUnavailable:
            return "The Realm adapter has not completed setup."
        case let .malformedRecordIdentifier(recordName, entityType):
            return "Record name \(recordName) does not contain a valid \(entityType) identifier."
        case let .duplicateTrackedEntityType(entityType):
            return "Tracked Realm entity type \(entityType) is present in more than one target Realm."
        case let .missingChangeMetadataConformance(entityType):
            return "Tracked Realm entity type \(entityType) must conform to ChangeMetadataRecordable."
        case let .systemFieldEncodingFailed(recordName):
            return "Could not durably encode CloudKit system fields for \(recordName)."
        case let .accountScopeUnavailable(entityType):
            return "No validated CloudKit account scope is active for \(entityType)."
        case let .accountScopeMismatch(entityType, expected, actual):
            let received = actual ?? "nil"
            return "CloudKit account scope mismatch for \(entityType); expected \(expected), received \(received)."
        case let .malformedStringEncodedInteger(entityType, propertyName):
            return "Realm integer property \(entityType).\(propertyName) could not be encoded for CloudKit."
        case .unknownInboundEntityType(let entityType):
            return "CloudKit delivered unknown Realm entity type \(entityType)."
        case let .unsupportedUploadProperty(entityType, propertyName):
            return "Realm property \(entityType).\(propertyName) has no supported CloudKit upload encoding."
        }
    }
}

enum RealmSwiftRemoteRecordDecodingError: Error, LocalizedError {
    case malformedField(recordName: String, propertyName: String, expected: String)

    var errorDescription: String? {
        switch self {
        case let .malformedField(recordName, propertyName, expected):
            "CloudKit record \(recordName) has a malformed \(propertyName) field; expected \(expected)."
        }
    }
}

enum RealmSwiftInboundPageCommitError: Error, Equatable {
    case transportNamespaceUnavailable
    case eventOutsideAdapterZone(recordName: String)
    case invalidEventOrdinal(eventKind: String, expected: Int, actual: Int)
    case invalidEventEntityType(recordName: String)
    case duplicateInboundEvent(recordName: String)
    case previousCursorMismatch
    case receiptNamespaceMismatch
    case receiptCursorMismatch
    case missingQuarantineBacking(lineageID: String)
    case quarantineEventMismatch(lineageID: String)
    case quarantineObservationChanged(lineageID: String)
    case deferredRelationshipBackingMismatch(
        recordName: String,
        expectedCount: Int,
        actualCount: Int
    )
    case pageSequenceExhausted
}

/// Acknowledging an upload requires the generation captured when its batch was
/// prepared. Sampling the current generation can acknowledge a newer edit.
enum RealmSwiftAdapterAcknowledgementError: Error, LocalizedError {
    case batchBelongsToAnotherAdapter
    case recordWasNotPrepared

    var errorDescription: String? {
        switch self {
        case .batchBelongsToAnotherAdapter:
            "The prepared batch belongs to another RealmSwiftAdapter."
        case .recordWasNotPrepared:
            "The acknowledgement contains a record that was not in the prepared batch."
        }
    }
}

/// Records prepared for one upload attempt. The mutation generations are captured
/// immutably so acknowledgements cannot accidentally sample newer local edits.
/// Module-internal receipts also let behavior tests inspect the captured snapshot.
struct RealmSwiftPreparedUploadBatch: @unchecked Sendable {
    let records: [CKRecord]
    let prepared: [PreparedRecordUpload]
    let matchingGenerations: [String: String]
    fileprivate let issuerID: UUID
}

/// A comparison receipt admitted by the target transaction. Carry its exact
/// revision into both remaining acknowledgement phases; a rejected comparison
/// must never fall through to generation-only acknowledgement.
private struct RealmSwiftAcceptedComparisonReceipt: Sendable {
    let context: BigSyncRecordRebaseContext
    let revision: String
}

/// Record identifiers prepared for one deletion attempt. The mutation
/// generations are captured immutably for generation-matched acknowledgement.
struct RealmSwiftPreparedDeletionBatch: @unchecked Sendable {
    let recordIDs: [CKRecord.ID]
    let prepared: [PreparedRecordDeletion]
    let matchingGenerations: [String: String]
    fileprivate let issuerID: UUID
}
import libzstd

//extension Realm {
//    public func safeWrite(_ block: (() throws -> Void)) throws {
//        if isInWriteTransaction {
//            try block()
//        } else {
//            try write(block)
//        }
//    }
//}

let bigSyncKitQueue = DispatchQueue(label: "BigSyncKit")

extension Realm: @unchecked Sendable { }

extension Array {
    func chunked(into size: Int) -> [[Element]] {
        return stride(from: 0, to: count, by: size).map {
            Array(self[$0..<Swift.min($0 + size, count)])
        }
    }
}

public protocol RealmSwiftAdapterDelegate: AnyObject {
    /**
     *  Asks the delegate to resolve conflicts for a managed object when using a custom mergePolicy.
     *  The delegate is expected to examine the change dictionary and optionally apply any of those changes to the managed object.
     *
     *  @param adapter    The `QSRealmSwiftAdapter` that is providing the changes.
     *  @param changeDictionary Dictionary containing keys and values with changes for the managed object. Values can be [NSNull null] to represent a nil value.
     *  @param object           The `RLMObject` that has changed on iCloud.
     */
    func realmSwiftAdapter(_ adapter:RealmSwiftAdapter, gotChanges changes: [String: Any], object: Object) -> Bool
}

public protocol RealmSwiftAdapterRecordProcessing: AnyObject {
    /**
     *  Called by the adapter before copying a property from the Realm object to the CloudKit record to upload to CloudKit.
     *  The method can then apply custom logic to encode the property in the record.
     *
     *  @param propertyname     The name of the property that is being processed
     *  @param object   The `RLMObject` that is going to have its record uploaded.
     *  @param record   The `CKRecord` that is being configured before being sent to CloudKit.
     *
     *  @return Boolean indicating whether the adapter should process property normally. Return false if property was already handled in this method.
     */
    func shouldProcessPropertyBeforeUpload(propertyName: String, object: Object, record: CKRecord) -> Bool

    /**
     *  Called by the adapter before copying a property from the CloudKit record that was just downloaded to the Realm object.
     *  The method can apply custom logic to save the property from the record to the object. An object implementing this method *should not* change the record itself.
     *
     *  @param propertyname     The name of the property that is being processed
     *  @param object   The `RLMObject` that corresponds to the downloaded record.
     *  @param record   The `CKRecord` that was downloaded from CloudKit.
     *
     *  @return Boolean indicating whether the adapter should process property normally. Return false if property was already handled in this method.
     */
    func shouldProcessPropertyInDownload(propertyName: String, object: Object, record: CKRecord) -> Bool
}

struct PendingRelationshipRequest: Sendable {
    let name: String
    let syncedEntityID: String
    let targetIdentifiers: [String]
    let sourceRecordChangeTag: String?
    let expectedModifiedAt: Date?
    let expectedExplicitlyModifiedAt: Date?
}

actor RealmProvider {
    let persistenceConfiguration: Realm.Configuration
    let targetConfigurations: [Realm.Configuration]

    @BigSyncBackgroundActor
    var persistenceRealm: Realm? {
        get {
            do {
                try Task.checkCancellation()
            } catch {
                return nil
            }
            return persistenceRealmObject
        }
    }
    @BigSyncBackgroundActor
    var targetReaderRealms: [Realm]? {
        get {
            do {
                try Task.checkCancellation()
            } catch {
                return nil
            }
            return targetReaderRealmObjects
        }
    }
    @RealmBackgroundActor
    var targetWriterRealms: [Realm]? {
        get {
            do {
                try Task.checkCancellation()
            } catch {
                return nil
            }
            return targetWriterRealmObjects
        }
    }



    @BigSyncBackgroundActor
    let persistenceRealmObject: Realm
    @BigSyncBackgroundActor
    let targetReaderRealmObjects: [Realm]
    @RealmBackgroundActor
    let targetWriterRealmObjects: [Realm]

    @BigSyncBackgroundActor
    let targetReaderRealmPerSchemaName: [String: Realm]
    @RealmBackgroundActor
    let targetWriterRealmPerSchemaName: [String: Realm]
    //    var persistenceRealm: Realm {
    //        get async {
    //            return try! await Realm(configuration: persistenceConfiguration, actor: BigSyncBackgroundActor.shared)
    //        }
    //    }
    //    var targetRealm: Realm {
    //        get async {
    //            return try! await Realm(configuration: targetConfiguration, actor: BigSyncBackgroundActor.shared)
    //        }
    //    }

    @BigSyncBackgroundActor
    init(
        persistenceConfiguration: Realm.Configuration,
        targetConfigurations: [Realm.Configuration]
    ) async throws {
        self.persistenceConfiguration = persistenceConfiguration
        self.targetConfigurations = targetConfigurations

        do {
            persistenceRealmObject = try await RealmWriteExecutionProtection.openRealm(
                configuration: persistenceConfiguration,
                actor: BigSyncBackgroundActor.shared
            )
            //            debugPrint("# persistence realm", persistenceRealmObject.configuration.fileURL)

            var targetReaderRealmObjects = [Realm]()
            for targetConfiguration in targetConfigurations {
                try await targetReaderRealmObjects.append(
                    RealmWriteExecutionProtection.openRealm(
                        configuration: targetConfiguration,
                        actor: BigSyncBackgroundActor.shared
                    )
                )
            }
            self.targetReaderRealmObjects = targetReaderRealmObjects

            var targetWriterRealmObjects = [Realm]()
#if DEBUG
            for targetConfiguration in targetConfigurations {
                let realmBackgroundActorRealm = try await RealmBackgroundActor.shared.cachedRealm(for: targetConfiguration)
                targetWriterRealmObjects.append(realmBackgroundActorRealm)
            }
#endif
            self.targetWriterRealmObjects = targetWriterRealmObjects
        } catch {
            throw error
        }

        var targetReaderRealmPerSchemaName = [String: Realm]()
        for targetReaderRealmObject in targetReaderRealmObjects {
            for objectType in targetReaderRealmObject.configuration.objectTypes ?? [] {
                targetReaderRealmPerSchemaName[objectType.className()] = targetReaderRealmObject
            }
        }
        self.targetReaderRealmPerSchemaName = targetReaderRealmPerSchemaName

        var targetWriterRealmPerSchemaName = [String: Realm]()
#if DEBUG
        for targetWriterRealmObject in targetWriterRealmObjects {
            for objectType in targetWriterRealmObject.configuration.objectTypes ?? [] {
                targetWriterRealmPerSchemaName[objectType.className()] = targetWriterRealmObject
            }
        }
#endif
        self.targetWriterRealmPerSchemaName = targetWriterRealmPerSchemaName
    }
}

struct ResultsChangeSet {
    var insertions: [String: (Set<String>, Date?)] = [:] // schemaName -> Set of insertions and latests explicitlyModifiedAt
    var modifications: [String: (Set<String>, Date?)] = [:] // schemaName -> Set of modification and latests explicitlyModifiedAts
    var trackedChangeHighWatermarks: [String: Date] = [:]
}

private struct PendingObjectChange {
    let objectID: String
    let modifiedAt: Date?
    let explicitlyModifiedAt: Date?
}

private struct RemoteDeletionSnapshot: Sendable {
    let recordName: String
    let entityType: String
    let objectIdentifier: String
}

private struct TrackingMutationIdentity: Sendable {
    let generation: String
    let replicaBindingGenerationIdentifier: String?
}

private struct RemoteRecordWriteCandidate {
    let record: CKRecord
    let objectType: Object.Type
    let objectIdentifier: any Sendable
    let syncedEntityID: String
    let syncedEntityState: SyncedEntityState
    let entityType: String
    let expectedMutationGeneration: String?
    let expectedModifiedAt: Date?
    let expectedExplicitlyModifiedAt: Date?
    let semanticReplacementDisposition:
        BigSyncInboundSemanticReplacementDisposition
}

private func latestExplicitlyModifiedAt(in changes: [PendingObjectChange]) -> Date? {
    changes.compactMap(\.explicitlyModifiedAt).max()
}

private func maxDate(_ lhs: Date?, _ rhs: Date?) -> Date? {
    switch (lhs, rhs) {
    case let (lhs?, rhs?):
        return max(lhs, rhs)
    case let (lhs?, nil):
        return lhs
    case let (nil, rhs?):
        return rhs
    case (nil, nil):
        return nil
    }
}

private func decodedCloudKitMap(_ value: Any?) -> [String: Any]? {
    guard let data = value as? Data,
          let raw = try? PropertyListSerialization.propertyList(
            from: data,
            options: [],
            format: nil
          ), let dictionary = raw as? NSDictionary else { return nil }
    // Inspect Foundation's literal keys before bridging to Swift Dictionary,
    // whose canonical String equality can silently discard a stored member.
    let keys = dictionary.allKeys.compactMap { $0 as? String }
    guard keys.count == dictionary.count,
          BigSyncStringIdentity.mapKeysAreUnambiguous(keys),
          let result = dictionary as? [String: Any],
          result.count == dictionary.count else { return nil }
    return result
}

private func encodedCloudKitMap(_ value: [String: Any]) throws -> Data {
    try PropertyListSerialization.data(
        fromPropertyList: value,
        format: .binary,
        options: 0
    )
}

private func usesStringEncodedIntegerTransport(
    propertyName: String,
    object: Object
) -> Bool {
    guard let modelType = type(of: object)
        as? BigSyncStringEncodedIntegerModel.Type else {
        return false
    }
    return modelType.bigSyncStringEncodedIntegerPropertyNames.contains(
        propertyName
    )
}

private func objectIdentifier(
    fromCloudKitRecordName recordName: String,
    expectedEntityType: String
) -> String? {
    let prefix = expectedEntityType + "."
    guard recordName.hasPrefix(prefix) else { return nil }
    let separator = recordName.index(before: prefix.endIndex)
    let identifierStart = recordName.index(after: separator)
    guard identifierStart < recordName.endIndex else { return nil }
    return String(recordName[identifierStart...])
}

private func objectIdentifier(
    from reference: CKRecord.Reference,
    expectedEntityType: String,
    expectedZoneID: CKRecordZone.ID
) -> String? {
    guard reference.recordID.zoneID == expectedZoneID else { return nil }
    return objectIdentifier(
        fromCloudKitRecordName: reference.recordID.recordName,
        expectedEntityType: expectedEntityType
    )
}

extension RealmSwiftAdapter: @unchecked Sendable { }

public final class RealmSwiftAdapter:
    NSObject,
    @preconcurrency ModelAdapter,
    TerminalSynchronizationStateModelAdapter,
    ChangeFeedResetMigrating {
    private static let mutationJournalRecoveryEntityTypePrefix =
        "__BigSyncKitMutationJournalRecovery.v2."
    private static let mutationJournalRecoveryVersion = 2
    /// Namespace identity for clients that intentionally do not bind their
    /// dataset to a replica generation. Manabi always supplies a generation.
    private static let unboundReplicaActivationIdentifier = "unbound-replica"

    private static var shouldSkipDebugDummySetup: Bool {
        let environment = ProcessInfo.processInfo.environment
        guard environment["MANABI_BIGSYNC_DEBUG_DUMMY_RECORDS"] == "1" else { return true }
        if environment["MANABI_UI_TEST_BYPASS_PASTEBOARD"] == "1" { return true }
        if environment["TEST_RUNNER_MANABI_TEST_USE_YOMITAN"] == "1" { return true }
        if environment["XCTestConfigurationFilePath"] != nil { return true }
        return false
    }

    public let persistenceRealmConfiguration: Realm.Configuration
    public let targetRealmConfigurations: [Realm.Configuration]
    public let excludedClassNames: [String]
    public let accountScopePropertyByClassName: [String: String]
    public let priorityEntityTypeNames: [String]
    public let committedInboundIdentityDeliveryEnabled: Bool
    public let zoneID: CKRecordZone.ID
    public var mergePolicy: MergePolicy = .custom
    public weak var delegate: RealmSwiftAdapterDelegate?
    public weak var recordProcessingDelegate: RealmSwiftAdapterRecordProcessing?
    public weak var modelAdapterDelegate: ModelAdapterDelegate?
    public var forceDataTypeInsteadOfAsset: Bool = false

    public var beforeInitialSetup: (() -> Void)?

    private let logger: Logging.Logger
    private let acknowledgementIssuerID = UUID()

    @BigSyncBackgroundActor
    private var cancelSync: Bool = false
    // New runs may prepare provenance after cancellation without enabling
    // normal setup or asynchronous journal forwarding ahead of that barrier.
    private var isPreparingFencedMigration = false
    @BigSyncBackgroundActor
    private var cancellationGeneration: UInt64 = 0
    @BigSyncBackgroundActor
    var activeAccountScopeIdentifier: String?
    @BigSyncBackgroundActor
    private var activeContainerIdentifier = ""
    @BigSyncBackgroundActor
    private var activeDatabaseScopeRawValue = CKDatabase.Scope.private.rawValue
    @BigSyncBackgroundActor
    private var activeReplicaBindingGenerationIdentifier: String?

    lazy var persistentAssetManager: PersistentAssetManager = {
        PersistentAssetManager(
            identifier: "\(recordZoneID.ownerName).\(recordZoneID.zoneName).\(targetRealmConfigurations.map { $0.fileURL?.lastPathComponent ?? UUID().uuidString } .joined(separator: "-")).\(targetRealmConfigurations.map { $0.schemaVersion } .reduce(0, +))",
            rootDirectoryURL: assetDirectoryURL
        )
    }()
    private let assetDirectoryURL: URL?

    var realmProvider: RealmProvider?

    //    var collectionNotificationTokens = [NotificationToken]()
    //    var collectionNotificationTokens = Set<AnyCancellable>()
    //    var pendingTrackingUpdates = [ObjectUpdate]()
    var modelTypes = [String: Object.Type]()
    public private(set) var hasChanges = false
    public private(set) var hasChangesCount: Int?
    @BigSyncBackgroundActor
    private var hasChangesNotificationSequence: UInt64 = 0

    private var resultsChangeSet = ResultsChangeSet()

    private var recentlyFetchedRecordModifiedAts = [String: Date]()

    private var appForegroundCancellable: AnyCancellable?
    private let immediateChecksSubject = PassthroughSubject<Void, Never>()
    @BigSyncBackgroundActor
    private let realmChangesSubject = PassthroughSubject<Void, Never>()
    @BigSyncBackgroundActor
    private var observedJournalRecordNames = [Int: Set<String>]()
    @BigSyncBackgroundActor
    private var observedRealmChangesTask: Task<Void, Never>?
    @BigSyncBackgroundActor
    private var observedRealmChangesTaskID: UUID?

    @BigSyncBackgroundActor
    private var cancellables = Set<AnyCancellable>()
    @BigSyncBackgroundActor
    var targetRealmEvidenceVersionTokens = [ObjectIdentifier: NotificationToken]()
    let evidenceInspectionCache = BigSyncEvidenceInspectionCache()

#if DEBUG
    @RealmBackgroundActor
    private var dummyRecordIdentifiers = Set<String>()
    var _testBeforeImportedRecordTargetWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testBeforeImportedRecordPersistenceWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testBeforeAuthoritativeOwnUploadQuarantineWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testBeforeRecordConflictDecisionWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testAfterComparisonApplication: (@Sendable (Object) throws -> Void)?
    var _testAfterConflictRecoveryEvidenceMutation:
        (@BigSyncBackgroundActor @Sendable () throws -> Void)?
    var _testAfterDisappearanceTargetWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testAfterDisappearanceTrackingWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testBeforeMissingServerTargetWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testBeforeMissingServerTrackingWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testBeforeRemoteDeletionTargetWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testAfterRemoteDeletionTargetWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testBeforeCleanupTrackingWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testBeforeCleanupTargetWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testBeforePendingMutationTrackingWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testAfterPendingMutationTrackingWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testBeforePendingRelationshipTargetWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testBeforePendingRelationshipTrackingWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testAfterUploadPreparationIdentityValidation:
        (@BigSyncBackgroundActor @Sendable () throws -> Void)?
    var _testAfterUploadComparisonWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testAfterUploadTrackingWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testAfterUploadJournalRetirement:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testAfterDeletionTrackingWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testAfterPendingRelationshipTargetWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testAfterDeletionMetadataTrackingAdmission:
        (@BigSyncBackgroundActor @Sendable () throws -> Void)?
    var _testAfterAcceptedRetainedDeletionTrackingAdmission:
        (@BigSyncBackgroundActor @Sendable () throws -> Void)?
    var _testBeforeMissingUploadTargetTrackingWrite:
        (@BigSyncBackgroundActor @Sendable () throws -> Void)?
    var _testAfterUploadRecordSelection:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testBeforePreparedMutationGenerationRecheck:
        (@BigSyncBackgroundActor @Sendable () throws -> Void)?
    var _testAfterComparisonReceiptIdentityValidation:
        (@BigSyncBackgroundActor @Sendable () throws -> Void)?
    var _testBeforeCursorTrackingWrite:
        (@BigSyncBackgroundActor @Sendable () throws -> Void)?
    var _testBeforeInboundIdentityAcknowledgementTrackingWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    @BigSyncBackgroundActor
    var _testJournalForwardingTrace: (@BigSyncBackgroundActor @Sendable (String) -> Void)?
    @BigSyncBackgroundActor
    private var journalForwardingTraceEventSequence: UInt64 = 0
    @BigSyncBackgroundActor
    private var journalForwardingTraceOperationSequence: UInt64 = 0
    private let journalForwardingTraceAdapterID = UUID()

    @BigSyncBackgroundActor
    private func beginJournalForwardingTraceOperation() -> UInt64 {
        guard _testJournalForwardingTrace != nil else { return 0 }
        journalForwardingTraceOperationSequence &+= 1
        return journalForwardingTraceOperationSequence
    }

    /// Synchronous, instance-scoped diagnostics; never suspends or changes admission.
    @BigSyncBackgroundActor
    private func traceJournalForwarding(_ message: @autoclosure () -> String) {
        guard let trace = _testJournalForwardingTrace else { return }
        journalForwardingTraceEventSequence &+= 1
        trace("MR-UNDO-NATIVE transaction-boundary adapter=\(journalForwardingTraceAdapterID) "
            + "event=\(journalForwardingTraceEventSequence) \(message())")
    }
    var _testBeforeChangeFeedResetCompletionMarkerWrite:
        (@BigSyncBackgroundActor @Sendable () throws -> Void)?
    var _testAfterChangeFeedResetPreparationSnapshot:
        (@BigSyncBackgroundActor @Sendable () throws -> Void)?
    var _testAfterRestoredMutationJournalSnapshot:
        (@BigSyncBackgroundActor @Sendable () throws -> Void)?
    var _testAfterChangeFeedResetPhaseSnapshot:
        (@BigSyncBackgroundActor @Sendable () throws -> Void)?
    var _testAfterChangeFeedReconciliationTargetSnapshot:
        (@BigSyncBackgroundActor @Sendable () throws -> Void)?
    var _testBeforeChangeFeedReconciliationTrackingWrite:
        (@BigSyncBackgroundActor @Sendable () throws -> Void)?
    var _testAfterChangeFeedReconciliationTrackingTargetSnapshot:
        (@BigSyncBackgroundActor @Sendable () throws -> Void)?
    var _testBeforeFencedResetTrackingWrite:
        (@BigSyncBackgroundActor @Sendable () throws -> Void)?
#endif

    private var isSetupInterrupted: Bool = false
    @BigSyncBackgroundActor
    private var setupTask: Task<Void, Error>?
    @BigSyncBackgroundActor
    private var setupGeneration = UUID()
    @BigSyncBackgroundActor
    private var initialSetupTask: Task<Void, Never>?

    public init(
        persistenceRealmConfiguration: Realm.Configuration,
        targetRealmConfigurations: [Realm.Configuration],
        excludedClassNames: [String],
        accountScopePropertyByClassName: [String: String] = [:],
        priorityEntityTypeNames: [String] = [],
        committedInboundIdentityDeliveryEnabled: Bool = false,
        recordZoneID: CKRecordZone.ID,
        logger: Logging.Logger,
        startSetupTask: Bool = true,
        assetDirectoryURL: URL? = nil
    ) {
        if persistenceRealmConfiguration.encryptionKey != nil
            || targetRealmConfigurations.contains(where: {
                $0.encryptionKey != nil
            }) {
            fatalError(
                "BigSyncKit does not support encrypted Realm configurations"
            )
        }
        self.persistenceRealmConfiguration = persistenceRealmConfiguration
        self.targetRealmConfigurations = targetRealmConfigurations
        let internalClassNames = BigSyncLocalRecordEvidence.classNames
        self.excludedClassNames = Array(Set(excludedClassNames + internalClassNames))
        self.accountScopePropertyByClassName =
            accountScopePropertyByClassName
        self.priorityEntityTypeNames = priorityEntityTypeNames
        self.committedInboundIdentityDeliveryEnabled =
            committedInboundIdentityDeliveryEnabled
        self.zoneID = recordZoneID
        self.logger = logger
        self.assetDirectoryURL = assetDirectoryURL

        super.init()

        BigSyncMutationPolicy(
            excludedClassNames: self.excludedClassNames,
            accountScopePropertyByClassName:
                accountScopePropertyByClassName
        ).install(
            configurations: targetRealmConfigurations
        )

        setupTypeNamesLookup()

        if startSetupTask {
            initialSetupTask = Task(priority: .utility) {
                @BigSyncBackgroundActor [weak self] in
                guard let self = self else { return }
                do {
                    try Task.checkCancellation()
                    try await ensureSetup()
                } catch is CancellationError {
                    // A synchronizer reset owns retrying setup after its
                    // cancellation barrier has cleared the tracking Realm.
                } catch {
                    logger.error("BigSyncKit initial Realm setup failed: \(error)")
                }
            }
        }
    }

    deinit {
        for cancellable in cancellables {
            cancellable.cancel()
        }
    }

    @BigSyncBackgroundActor
    public func resetSyncCaches() async throws {
        try await resetSyncCaches(requiredTransport: nil)
    }

    @BigSyncBackgroundActor
    private func resetSyncCaches(
        requiredTransport: InboundPageNamespace?,
        requiredResetMode: ChangeFeedResetMode? = nil
    ) async throws {
        let shouldResumeAfterReset = !cancelSync
        if shouldResumeAfterReset {
            cancelSynchronization()
        }
        let resetCancellationGeneration = cancellationGeneration
        // A migration reset deliberately advances its own cancellation generation.
        // Later continuations must retain that new cut, not its caller's old cut.
        func validateFencedResetContinuation() throws {
            guard let requiredTransport else { return }
            try Task.checkCancellation()
            guard cancellationGeneration == resetCancellationGeneration,
                  activeTransportMatches(requiredTransport) else {
                throw CancellationError()
            }
        }
        await waitForCancellation()
        try validateFencedResetContinuation()

        let activeSetupTask = setupTask
        activeSetupTask?.cancel()
        _ = try? await activeSetupTask?.value
        try validateFencedResetContinuation()
        setupTask = nil
        // A destructive reset invalidates setup readiness before any tracking
        // mutation. If a Realm write below fails, the next
        // synchronization must retry setup rather than use a partially cleared
        // provider.
        isSetupInterrupted = true
        invalidateTokens()

        // Account replacement and backup-restore recovery can run before the
        // asynchronous RealmProvider setup task has published its Realms. A
        // missing provider must not turn a destructive reset into a successful
        // no-op: open just the tracking Realm and establish the same durable
        // empty-state postcondition. The target Realms intentionally remain
        // untouched; their mutation journals are the recovery source that the
        // next setup forwards into fresh tracking state.
        let persistenceRealm: Realm
        if let configuredPersistenceRealm = realmProvider?.persistenceRealm {
            persistenceRealm = configuredPersistenceRealm
        } else {
            persistenceRealm = try await RealmWriteExecutionProtection.openRealm(
                configuration: persistenceRealmConfiguration,
                actor: BigSyncBackgroundActor.shared
            )
        }
        try validateFencedResetContinuation()
#if DEBUG
        if requiredTransport != nil { try _testBeforeFencedResetTrackingWrite?() }
#endif
        let trackingWasReset = try await persistenceRealm.asyncWritePreservingOwnership {
            try validateFencedResetContinuation()
            let rebuildState = persistenceRealm.object(
                ofType: RebuildProvenanceState.self,
                forPrimaryKey: RebuildProvenanceState.primaryKeyValue
            )
            if let requiredTransport {
                guard let rebuildState, let requiredResetMode,
                      rebuildState.accountScopeIdentifier == requiredTransport.accountScopeIdentifier,
                      rebuildState.epoch == requiredTransport.changeFeedEpoch,
                      changeFeedResetMode(for: rebuildState) == requiredResetMode else {
                    throw CancellationError()
                }
                // A phase owner can finish preparation while this reset waits.
                // Only its requested marker grants capture-and-clear authority.
                if isCompletedChangeFeedReset(rebuildState)
                    || (rebuildState.isActive && rebuildState.phase != "requested") {
                    return false
                }
                guard rebuildState.isActive && rebuildState.phase == "requested" else {
                    throw CancellationError()
                }
            }
            let rebuildingForChangeFeed = rebuildState?.isActive == true
            // Capture all existing rows before clearing them. Repeating this
            // transaction after a crash is safe: primary-key upserts retain
            // the original proof while the old rows are still present.
            if rebuildingForChangeFeed, let rebuildState {
                // Do not let a failed old-account migration contribute proof
                // to this account/epoch. This transaction is the durable
                // capture-and-clear boundary.
                persistenceRealm.delete(persistenceRealm.objects(RebuildProvenance.self))
                for entity in persistenceRealm.objects(SyncedEntity.self) where isOwnedEntityType(entity.entityType) {
                    let provenance = RebuildProvenance()
                    provenance.identifier = entity.identifier
                    provenance.entityType = entity.entityType
                    // A decoded archive is strongest proof, but a formerly
                    // server-backed tracking state must remain conservative if
                    // its system-fields archive was lost or corrupted.
                    // `.new` and `.deletedLocally` remain local intent and
                    // are handled by their durable pending generation below.
                    provenance.hadValidServerRecord =
                        hasValidServerRecordProof(entity)
                        || hadPriorServerMembership(entity)
                    provenance.priorState = entity.state
                    provenance.priorPendingGeneration = entity.pendingGeneration
                    provenance
                        .priorPendingReplicaBindingGenerationIdentifier =
                            entity
                                .pendingReplicaBindingGenerationIdentifier
                    provenance.accountScopeIdentifier = rebuildState.accountScopeIdentifier
                    provenance.epoch = rebuildState.epoch
                    persistenceRealm.add(provenance, update: .modified)
                }
                rebuildState.serverBootstrapStarted = false
                rebuildState.phase = "trackingReset"
            }
            // The tracking schema is owned by BigSyncKit. Delete the known
            // types explicitly so a configuration with `objectTypes == nil`
            // cannot accidentally turn reset into another successful no-op.
            persistenceRealm.delete(
                persistenceRealm.objects(PendingRelationship.self)
            )
            persistenceRealm.delete(persistenceRealm.objects(SyncedEntity.self))
            persistenceRealm.delete(
                persistenceRealm.objects(SyncedEntityType.self)
            )
            persistenceRealm.delete(persistenceRealm.objects(ServerToken.self))
            // The destination replica must never publish the source replica's
            // unacknowledged identities. Same-account token recovery still
            // needs to replay them.
            if requiredResetMode == .localDatasetRebootstrap,
               persistenceRealm.schema.objectSchema.contains(where: {
                   $0.className == BigSyncPendingInboundIdentityDelivery.className()
               }),
               let delivery = persistenceRealm.object(
                   ofType: BigSyncPendingInboundIdentityDelivery.self,
                   forPrimaryKey: BigSyncPendingInboundIdentityDelivery.canonicalID
               ) {
                persistenceRealm.delete(delivery)
            }
            // Page receipts are the proof that makes committed quarantine
            // evidence eligible for retirement. Resetting the receipts must
            // invalidate the corresponding references as one transaction;
            // otherwise a later page could retire evidence without retained
            // proof for the page that committed it.
            for quarantine in persistenceRealm.objects(
                BigSyncInboundSemanticQuarantine.self
            ) {
                quarantine.committedPageSequence = 0
                quarantine.committedPageReceiptID = ""
                quarantine.committedPageOutcomeDigestHex = ""
            }
            persistenceRealm.delete(
                persistenceRealm.objects(BigSyncInboundPageReceipt.self)
            )
            return true
        }

        try validateFencedResetContinuation()
        if trackingWasReset {
            // Nothing from the prior account/setup may be carried into the fresh
            // provider. Durable target-journal entries are deliberately not
            // cleared and will be rediscovered by setup.
            realmProvider = nil
            resultsChangeSet = ResultsChangeSet()
            recentlyFetchedRecordModifiedAts.removeAll(keepingCapacity: false)
            observedJournalRecordNames.removeAll(keepingCapacity: false)
            hasChanges = false
            hasChangesCount = 0
            persistentAssetManager.clearAssetFiles()
        }

        guard shouldResumeAfterReset,
              cancellationGeneration == resetCancellationGeneration else {
            isSetupInterrupted = true
            return
        }
        isSetupInterrupted = true
        try await unsetCancellation()
        try validateFencedResetContinuation()
    }

    @BigSyncBackgroundActor
    func invalidateTokens() {
        //        debugPrint("# invalidateRealmAndTokens()")
        for cancellable in cancellables {
            cancellable.cancel()
        }
        cancellables.removeAll()
        for token in targetRealmEvidenceVersionTokens.values {
            token.invalidate()
        }
        targetRealmEvidenceVersionTokens.removeAll()
        evidenceInspectionCache.clear()
    }

    static public func defaultPersistenceConfiguration() -> Realm.Configuration {
        var configuration = Realm.Configuration()
        configuration.schemaVersion = 20
        configuration.shouldCompactOnLaunch = { totalBytes, usedBytes in
            // totalBytes refers to the size of the file on disk in bytes (data + free space)
            // usedBytes refers to the number of bytes used by data in the file

            // Compact if the file is over size and less than some % 'used'
            let targetBytes = 30 * 1024 * 1024
            return (totalBytes > targetBytes) && (Double(usedBytes) / Double(totalBytes)) < 0.8
        }
        configuration.objectTypes = [
            SyncedEntity.self,
            SyncedEntityType.self,
            PendingRelationship.self,
            ServerToken.self,
            RebuildProvenance.self,
            RebuildProvenanceState.self,
            BigSyncInboundSemanticQuarantine.self,
            BigSyncInboundPageReceipt.self,
            BigSyncPendingInboundIdentityDelivery.self
        ]
        return configuration
    }

    func setupTypeNamesLookup() {
        for targetRealmConfiguration in targetRealmConfigurations {
            targetRealmConfiguration.objectTypes?.forEach { objectType in
                modelTypes[objectType.className()] = objectType as? Object.Type
            }
        }
    }

    @BigSyncBackgroundActor
    public func cancelSynchronization() {
        //        debugPrint("# cancel")
        cancelSync = true
        cancellationGeneration &+= 1
        initialSetupTask?.cancel()
        setupTask?.cancel()
        observedRealmChangesTask?.cancel()
    }

    @BigSyncBackgroundActor
    public func waitForCancellation() async {
        let barrier = captureCancellationBarrier()
        await barrier()
    }

    @BigSyncBackgroundActor
    public func captureCancellationBarrier() -> @BigSyncBackgroundActor @Sendable () async -> Void {
        let generation = cancellationGeneration
        let capturedSetupGeneration = setupGeneration
        let activeInitialSetupTask = initialSetupTask
        let activeSetupTask = setupTask
        let activeObservedRealmChangesTask = observedRealmChangesTask
        activeInitialSetupTask?.cancel()
        activeSetupTask?.cancel()
        activeObservedRealmChangesTask?.cancel()
        return { [weak self] in
            await activeInitialSetupTask?.value
            _ = try? await activeSetupTask?.value
            await activeObservedRealmChangesTask?.value
            guard let self,
                  self.cancellationGeneration == generation,
                  self.setupGeneration == capturedSetupGeneration else { return }
            self.initialSetupTask = nil
        }
    }

    @BigSyncBackgroundActor
    public func activateAccountScope(
        _ accountScopeIdentifier: String
    ) async throws {
        guard !accountScopeIdentifier.isEmpty else {
            throw RealmSwiftAdapterError.accountScopeUnavailable(
                entityType: "*"
            )
        }
        activeAccountScopeIdentifier = accountScopeIdentifier
    }

    @BigSyncBackgroundActor
    public func activateReplicaBinding(
        accountScopeIdentifier: String,
        replicaBindingGenerationIdentifier: String?
    ) async throws {
        try await activateAccountScope(accountScopeIdentifier)
        activeReplicaBindingGenerationIdentifier =
            replicaBindingGenerationIdentifier
        if let persistenceRealm = realmProvider?.persistenceRealm {
            updateHasChanges(realm: persistenceRealm)
        }
    }

    @BigSyncBackgroundActor
    public func activateTransportNamespace(
        containerIdentifier: String,
        databaseScope: CKDatabase.Scope
    ) async throws {
        guard !containerIdentifier.isEmpty else {
            throw BigSyncAccountScopeLeaseError.unavailable
        }
        activeContainerIdentifier = containerIdentifier
        activeDatabaseScopeRawValue = databaseScope.rawValue
    }

    @BigSyncBackgroundActor
    public func semanticPublicationBlockers() async throws
        -> [CloudKitSynchronizer.DomainBlocker] {
        guard let persistenceRealm = realmProvider?.persistenceRealm else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
        guard let activeAccountScopeIdentifier else {
            throw BigSyncAccountScopeLeaseError.unavailable
        }
        // Do not async-refresh a shared handle that may currently be
        // inside another reentrant owner's write. The committed snapshot helper
        // advances only an unowned live handle and otherwise freezes the read
        // transaction version beneath that provisional write.
        let committedPersistence = committedRealmReadSnapshot(
            in: persistenceRealm
        )
        var blockers = [CloudKitSynchronizer.DomainBlocker]()
        let quarantines = activeInboundSemanticQuarantines(
            accountScopeIdentifier: activeAccountScopeIdentifier,
            in: committedPersistence
        ).count
        if quarantines > 0 {
            blockers.append(.init(
                code: "inbound-semantic-quarantine",
                detail: String(quarantines)
            ))
        }
        let deferredRelationships = committedPersistence.objects(
            PendingRelationship.self
        ).count
        if deferredRelationships > 0 {
            blockers.append(.init(
                code: "deferred-relationships",
                detail: String(deferredRelationships)
            ))
        }
        if let context = recordRebaseContext {
            for target in realmProvider?.targetReaderRealms ?? [] {
                let (inspection, _) = try inspectRecordEvidenceCached(
                    in: target,
                    context: context
                )
                if inspection.hasSubmissionDebt {
                    blockers.append(.init(code: "unresolved-record-submission", detail: String(inspection.unresolvedSubmissionCount)))
                }
                for issue in inspection.issues {
                    blockers.append(.init(code: "comparison-evidence-inconsistent", detail: issue))
                }
            }
        }
        return blockers
    }

    /// Returns whether semantic admission has quarantined any received record
    /// for this exact model/account. Callers use this as a readiness fence;
    /// quarantined records are never treated as silently absent additive data.
    @BigSyncBackgroundActor
    public func hasInboundSemanticQuarantine(
        entityType: String,
        accountScopeIdentifier: String,
        semanticScopeIdentifier: String? = nil
    ) throws -> Bool {
        guard let persistenceRealm = realmProvider?.persistenceRealm else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
        guard activeAccountScopeIdentifier == accountScopeIdentifier else {
            return false
        }
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        let snapshot = committedRealmReadSnapshot(in: persistenceRealm)
        try validateOwner()
        let matchingAccount = activeInboundSemanticQuarantines(
            accountScopeIdentifier: accountScopeIdentifier,
            in: snapshot
        ).where { $0.entityType == entityType }
        guard let semanticScopeIdentifier else {
            return !matchingAccount.isEmpty
        }
        return !matchingAccount.where {
            $0.semanticScopeIdentifier == semanticScopeIdentifier
                || $0.semanticScopeIdentifier == nil
        }.isEmpty
    }

    @BigSyncBackgroundActor
    func activeInboundSemanticQuarantines(
        accountScopeIdentifier: String?,
        in persistenceRealm: Realm
    ) -> Results<BigSyncInboundSemanticQuarantine> {
        let containerIdentifier = activeContainerIdentifier
        let databaseScopeRawValue = activeDatabaseScopeRawValue
        let zoneOwnerName = recordZoneID.ownerName
        let zoneName = recordZoneID.zoneName
        let replicaActivationIdentifier =
            activeReplicaBindingGenerationIdentifier
                ?? Self.unboundReplicaActivationIdentifier
        let changeFeedEpoch = persistenceRealm.object(
            ofType: RebuildProvenanceState.self,
            forPrimaryKey: RebuildProvenanceState.primaryKeyValue
        )?.epoch ?? 0
        return persistenceRealm.objects(
            BigSyncInboundSemanticQuarantine.self
        ).where {
            $0.accountScopeIdentifier == accountScopeIdentifier
                && $0.containerIdentifier == containerIdentifier
                && $0.databaseScopeRawValue == databaseScopeRawValue
                && $0.zoneOwnerName == zoneOwnerName
                && $0.zoneName == zoneName
                && $0.replicaActivationIdentifier
                    == replicaActivationIdentifier
                && $0.changeFeedEpoch == changeFeedEpoch
        }
    }

    @BigSyncBackgroundActor
    private func activeIdentityQuarantines(in tracking: Realm) -> Results<BigSyncInboundSemanticQuarantine> {
        let ambiguousDeletion = BigSyncAmbiguousIdentityDeletion.validationCode
        return activeInboundSemanticQuarantines(
            accountScopeIdentifier: activeAccountScopeIdentifier,
            in: tracking
        ).where { $0.eventKind == "live" || $0.validationCode == ambiguousDeletion }
    }

    @BigSyncBackgroundActor
    private func identityQuarantinedRecordNames(in tracking: Realm) -> Set<String> {
        Set(activeIdentityQuarantines(in: tracking).lazy.filter {
            self.realmObjectClass(name: $0.entityType) is BigSyncInboundSemanticIdentityValidating.Type
        }.map(\.recordName))
    }

    @BigSyncBackgroundActor
    private func unreceiptedIdentityObservations(
        for recordNames: [String], in tracking: Realm
    ) -> [String: [InboundIdentityQuarantineEvidence.Observation]] {
        guard !recordNames.isEmpty else { return [:] }
        var observations = [String: [InboundIdentityQuarantineEvidence.Observation]]()
        for row in activeIdentityQuarantines(in: tracking).where({
            $0.recordName.in(recordNames) && $0.committedPageSequence == 0
        }) where !row.importRunIdentifier.isEmpty
            && row.committedPageReceiptID.isEmpty && row.committedPageOutcomeDigestHex.isEmpty {
            guard realmObjectClass(name: row.entityType) is BigSyncInboundSemanticIdentityValidating.Type else { continue }
            observations[row.recordName, default: []].append(.init(
                lineageID: row.lineageID, importRunIdentifier: row.importRunIdentifier
            ))
        }
        return observations
    }

    @BigSyncBackgroundActor
    private func identityQuarantineEvidence(
        entityType: String,
        currentObservationIdentifier: String?,
        priorObservations: [InboundIdentityQuarantineEvidence.Observation]
    ) -> InboundIdentityQuarantineEvidence? {
        guard currentObservationIdentifier != nil || !priorObservations.isEmpty,
              realmObjectClass(name: entityType) is BigSyncInboundSemanticIdentityValidating.Type else { return nil }
        return .init(
            cancellationGeneration: cancellationGeneration,
            currentObservationIdentifier: currentObservationIdentifier,
            priorUnreceiptedObservations: priorObservations
        )
    }

    @BigSyncBackgroundActor
    private func inboundLiveResult(
        for record: CKRecord,
        ordinal: Int,
        disposition: InboundLiveDisposition,
        importRunIdentifier: String,
        priorObservations: [InboundIdentityQuarantineEvidence.Observation]
    ) -> InboundLiveResult {
        let currentObservation: String?
        if case .quarantined = disposition {
            currentObservation = importRunIdentifier
        } else {
            currentObservation = nil
        }
        return .init(
            event: .init(ordinal: ordinal, entityType: record.recordType, recordID: record.recordID),
            disposition: disposition,
            identityQuarantineEvidence: identityQuarantineEvidence(
                entityType: record.recordType,
                currentObservationIdentifier: currentObservation,
                priorObservations: priorObservations
            )
        )
    }

    @BigSyncBackgroundActor
    public func serverRecordEvidence(
        recordName: String,
        expectedEntityType: String
    ) throws -> BigSyncServerRecordEvidence? {
        guard let persistenceRealm = realmProvider?.persistenceRealm else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
        guard activeAccountScopeIdentifier != nil else { return nil }
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        let snapshot = committedRealmReadSnapshot(in: persistenceRealm)
        try validateOwner()
        guard let entity = snapshot.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: recordName
        ), entity.entityType == expectedEntityType,
           entity.entityState == .synced,
           entity.pendingGeneration == nil else { return nil }
        var targetSnapshots = [String: Realm]()
        let evidence = serverRecordEvidence(
            for: entity, targetSnapshots: &targetSnapshots
        )
        try validateOwner()
        return evidence
    }

    /// Enumerates current-account server membership known at the adapter's
    /// consumed change-token boundary. A record remains a server member while
    /// a newer local generation is pending, so this deliberately accepts a
    /// retained valid CKRecord for changed/deleted-locally tracking rows. Use
    /// the single-record overload when an exact fully uploaded record state is
    /// required (for example, immutable activation publication proof).
    ///
    /// This remains tracking-Realm-driven: target-Realm presence is never
    /// evidence that an account-unscoped object belongs to the active account.
    @BigSyncBackgroundActor
    public func serverRecordEvidence(
        entityTypes: Set<String>
    ) throws -> [BigSyncServerRecordEvidence] {
        guard !entityTypes.isEmpty else { return [] }
        guard activeAccountScopeIdentifier != nil else {
            throw RealmSwiftAdapterError.accountScopeUnavailable(
                entityType: "*"
            )
        }
        guard let persistenceRealm = realmProvider?.persistenceRealm else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        let snapshot = committedRealmReadSnapshot(in: persistenceRealm)
        try validateOwner()
        var targetSnapshots = [String: Realm]()
        var evidence = [BigSyncServerRecordEvidence]()
        for entity in snapshot.objects(SyncedEntity.self).filter(
            "entityType IN %@",
            Array(entityTypes)
        ) {
            switch entity.entityState {
            case .synced, .changed, .deletedLocally:
                break
            case .new, .deletedRemotely, .recreatingRemotely,
                 .awaitingServerEvidence:
                continue
            }
            if let item = serverRecordEvidence(
                for: entity, targetSnapshots: &targetSnapshots
            ) {
                evidence.append(item)
            }
        }
        try validateOwner()
        return evidence.sorted { lhs, rhs in
            if lhs.entityType != rhs.entityType {
                return lhs.entityType < rhs.entityType
            }
            return lhs.recordName < rhs.recordName
        }
    }

    /// Both public evidence queries use the same committed account and record
    /// identity checks. A provisional target reassignment or tracking receipt
    /// must not become durable publication or membership evidence.
    @BigSyncBackgroundActor
    private func serverRecordEvidence(
        for entity: SyncedEntity,
        targetSnapshots: inout [String: Realm]
    ) -> BigSyncServerRecordEvidence? {
        if accountScopePropertyByClassName[entity.entityType] != nil {
            guard let target = realmProvider?
                .targetReaderRealmPerSchemaName[entity.entityType] else {
                return nil
            }
            let targetIdentity = BigSyncMutationTrackingRegistry.identity(
                for: target.configuration
            )
            if targetSnapshots[targetIdentity] == nil {
                targetSnapshots[targetIdentity] =
                    committedRealmReadSnapshot(in: target)
            }
            guard let snapshot = targetSnapshots[targetIdentity],
                  syncedEntityIsEligibleForActiveAccount(
                    entity, targetReadSnapshot: snapshot
                  ) else { return nil }
        }
        guard let record = getRecord(for: entity),
              record.recordID.recordName == entity.identifier,
              record.recordID.zoneID == recordZoneID,
              record.recordType == entity.entityType,
              let changeTag = record.recordChangeTag, !changeTag.isEmpty,
              let modifiedAt = record.modificationDate else { return nil }
        return BigSyncServerRecordEvidence(
            recordName: entity.identifier,
            entityType: entity.entityType,
            recordChangeTag: changeTag,
            serverModifiedAt: modifiedAt
        )
    }

    /// Captures inspection configurations without opening the operational
    /// provider, starting observers, or discovering/forwarding mutations.
    /// Inspection performs no writes, but retains each Realm's coordinated
    /// access mode: an immutable readOnly open is unsafe beside live writers.
    /// Only existing files at the exact schema version are eligible.
    @BigSyncBackgroundActor
    func preparePublicationRestorationInspection() async throws
        -> PublicationRestorationInspection? {
        func inspectionConfiguration(_ configuration: Realm.Configuration)
            -> Realm.Configuration? {
            var inspection = configuration
            if configuration.inMemoryIdentifier == nil {
                guard let url = configuration.fileURL,
                      FileManager.default.fileExists(atPath: url.path) else {
                    return nil
                }
                guard (try? schemaVersionAtURL(url)) == configuration.schemaVersion
                else { return nil }
                inspection.migrationBlock = nil
                inspection.shouldCompactOnLaunch = nil
                inspection.deleteRealmIfMigrationNeeded = false
                inspection.seedFilePath = nil
            }
            return inspection
        }
        guard let persistence = inspectionConfiguration(persistenceRealmConfiguration)
        else { return nil }
        var targets = [Realm.Configuration]()
        for configuration in targetRealmConfigurations {
            guard let target = inspectionConfiguration(configuration) else { return nil }
            targets.append(target)
        }
        return PublicationRestorationInspection(
            adapter: self,
            persistenceConfiguration: persistence,
            targetConfigurations: targets
        )
    }

    @BigSyncBackgroundActor
    struct PublicationRestorationInspection {
        fileprivate let adapter: RealmSwiftAdapter
        fileprivate let persistenceConfiguration: Realm.Configuration
        fileprivate let targetConfigurations: [Realm.Configuration]

        /// Non-suspending final inspection, after account revalidation. These
        /// views never become the operational adapter's setup-completion flag.
        func matches(
            _ evidence: BigSyncDurablePublicationEvidence,
            containerIdentifier: String,
            databaseScope: CKDatabase.Scope
        ) throws -> Bool {
            // Drain Objective-C autoreleases here as well as Swift references.
            // Inspection must not retain old snapshots or prolong Realm
            // handles beyond the non-suspending local cutoff.
            return try autoreleasepool {
                try Task.checkCancellation()
                guard adapter.recordZoneID.ownerName == evidence.zoneOwnerName,
                      adapter.recordZoneID.zoneName == evidence.zoneName else {
                    return false
                }
                // Recheck existence/version after suspended account work, before
                // any open. No operational adapter setup, migration callbacks,
                // compaction, seed copying, or model mutations occur here.
                for configuration in [persistenceConfiguration] + targetConfigurations {
                    if configuration.inMemoryIdentifier == nil {
                        guard let url = configuration.fileURL,
                              FileManager.default.fileExists(atPath: url.path),
                              (try? schemaVersionAtURL(url)) == configuration.schemaVersion
                        else { return false }
                    }
                }
                let livePersistenceRealm = try RealmWriteExecutionProtection.openRealm(configuration: persistenceConfiguration)
                for configuration in targetConfigurations {
                    let liveRealm = try RealmWriteExecutionProtection.openRealm(configuration: configuration)
                    // A coordinated open can reuse a handle held by another
                    // writer. Read its committed base, not provisional debt.
                    // An immutable read-only configuration is already stable.
                    let realm = configuration.readOnly ? liveRealm
                        : adapter.committedRealmReadSnapshot(in: liveRealm)
                    if let binding = evidence.replicaBindingGenerationIdentifier {
                        let parts = [evidence.accountScopeIdentifier, containerIdentifier, String(databaseScope.rawValue),
                                     evidence.zoneOwnerName, evidence.zoneName, binding]
                        let context = BigSyncRecordRebaseContext(
                            namespace: parts.map { "\($0.utf8.count):\($0)" }.joined(),
                            account: evidence.accountScopeIdentifier, binding: binding,
                            preservationNamespace: parts.dropLast().map { "\($0.utf8.count):\($0)" }.joined())
                        let inspection = try adapter.inspectRecordEvidence(in: realm, context: context)
                        guard inspection.isConsistent, !inspection.hasSubmissionDebt else { return false }
                    } else if adapter.modelTypes.contains(where: { entry in
                        entry.value is BigSyncRecordContractProviding.Type
                            && !adapter.excludedClassNames.contains(entry.key)
                            && realm.schema.objectSchema.contains(where: { $0.className == entry.key })
                    }) {
                        // Adopted comparison evidence always has a concrete
                        // binding. An unbound legacy receipt cannot certify it.
                        return false
                    }
                    for mutation in realm.objects(BigSyncPendingMutation.self) {
                        guard adapter.isOwnedEntityType(mutation.entityType),
                              mutation.replicaBindingGenerationIdentifier
                                == evidence.replicaBindingGenerationIdentifier
                        else { continue }
                        if adapter.accountScopePropertyByClassName[mutation.entityType] == nil
                            || mutation.accountScopeIdentifier == evidence.accountScopeIdentifier {
                            return false
                        }
                    }
                }
                // Cursor, epoch and pending tracking state must come from one
                // committed version, including after refresh callback reentry.
                let persistenceRealm = persistenceConfiguration.readOnly
                    ? livePersistenceRealm
                    : adapter.committedRealmReadSnapshot(in: livePersistenceRealm)
                let rebuild = persistenceRealm.object(
                    ofType: RebuildProvenanceState.self,
                    forPrimaryKey: RebuildProvenanceState.primaryKeyValue
                )
                guard rebuild?.isActive != true,
                      (rebuild?.epoch ?? 0) == evidence.changeFeedEpoch else {
                    return false
                }
                for entity in persistenceRealm.objects(SyncedEntity.self) {
                    guard adapter.isOwnedEntityType(entity.entityType),
                          entity.pendingReplicaBindingGenerationIdentifier
                            == evidence.replicaBindingGenerationIdentifier else { continue }
                    switch entity.entityState {
                    case .new, .changed, .deletedLocally:
                        return false
                    default:
                        break
                    }
                }
                guard let token = persistenceRealm.objects(ServerToken.self).first?.token
                else { return false }
                return CloudKitSynchronizer.makeConsumedServerBoundaryIdentifier(
                    containerIdentifier: containerIdentifier,
                    databaseScope: databaseScope,
                    accountScopeIdentifier: evidence.accountScopeIdentifier,
                    replicaBindingGenerationIdentifier:
                        evidence.replicaBindingGenerationIdentifier,
                    recordZoneID: adapter.recordZoneID,
                    changeFeedEpoch: evidence.changeFeedEpoch,
                    cursorData: token
                ) == evidence.consumedServerBoundaryIdentifier
            }
        }
    }

    @BigSyncBackgroundActor
    public func currentServerBoundaryIdentifier(
        containerIdentifier: String,
        databaseScope: CKDatabase.Scope
    ) throws -> String? {
        guard let account = activeAccountScopeIdentifier else { return nil }
        return try consumedServerBoundaryIdentifier(
            accountScopeIdentifier: account,
            replicaBindingGenerationIdentifier:
                activeReplicaBindingGenerationIdentifier,
            containerIdentifier: containerIdentifier,
            databaseScope: databaseScope
        )
    }

    @BigSyncBackgroundActor
    public func consumedServerBoundaryIdentifier(
        accountScopeIdentifier: String,
        replicaBindingGenerationIdentifier: String?,
        containerIdentifier: String,
        databaseScope: CKDatabase.Scope
    ) throws -> String? {
        guard let persistenceRealm = realmProvider?.persistenceRealm else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
        guard activeAccountScopeIdentifier == accountScopeIdentifier,
              activeReplicaBindingGenerationIdentifier
                == replicaBindingGenerationIdentifier else {
            return nil
        }
        // Cursor and change-feed epoch form one durable publication identity.
        // Read them from one committed tracking version so a provisional token
        // or rebuild transition cannot be paired with the other's old value.
        let committedPersistence = committedRealmReadSnapshot(
            in: persistenceRealm
        )
        guard let token = committedPersistence.objects(
            ServerToken.self
        ).first?.token else {
            return nil
        }
        let changeFeedEpoch = committedPersistence.object(
            ofType: RebuildProvenanceState.self,
            forPrimaryKey: RebuildProvenanceState.primaryKeyValue
        )?.epoch ?? 0
        return CloudKitSynchronizer.makeConsumedServerBoundaryIdentifier(
            containerIdentifier: containerIdentifier,
            databaseScope: databaseScope,
            accountScopeIdentifier: accountScopeIdentifier,
            replicaBindingGenerationIdentifier:
                replicaBindingGenerationIdentifier,
            recordZoneID: recordZoneID,
            changeFeedEpoch: changeFeedEpoch,
            cursorData: token
        )
    }

    @BigSyncBackgroundActor
    public func changeFeedEpoch() throws -> Int? {
        guard let persistenceRealm = realmProvider?.persistenceRealm else {
            throw RealmSwiftAdapterError.setupUnavailable
        }
        let committedPersistence = committedRealmReadSnapshot(
            in: persistenceRealm
        )
        return committedPersistence.object(
            ofType: RebuildProvenanceState.self,
            forPrimaryKey: RebuildProvenanceState.primaryKeyValue
        )?.epoch ?? 0
    }

    @BigSyncBackgroundActor
    private func pendingMutationIsEligibleForActiveTransport(
        _ mutation: BigSyncPendingMutationSnapshot
    ) -> Bool {
        pendingMutationIsEligibleForActiveTransport(
            entityType: mutation.entityType,
            accountScopeIdentifier: mutation.accountScopeIdentifier,
            replicaBindingGenerationIdentifier:
                mutation.replicaBindingGenerationIdentifier
        )
    }

    /// Checks transport fencing without resolving the mutation's target
    /// object. Callers that only need eligibility avoid the extra primary-key
    /// lookup used to derive a full upload snapshot's deletion state.
    @BigSyncBackgroundActor
    func pendingMutationIsEligibleForActiveTransport(
        _ mutation: BigSyncPendingMutation
    ) -> Bool {
        pendingMutationIsEligibleForActiveTransport(
            entityType: mutation.entityType,
            accountScopeIdentifier: mutation.accountScopeIdentifier,
            replicaBindingGenerationIdentifier:
                mutation.replicaBindingGenerationIdentifier
        )
    }

    @BigSyncBackgroundActor
    private func pendingMutationIsEligibleForActiveTransport(
        entityType: String,
        accountScopeIdentifier: String?,
        replicaBindingGenerationIdentifier: String?
    ) -> Bool {
        if accountScopePropertyByClassName[entityType] != nil {
            guard let activeAccountScopeIdentifier,
                  accountScopeIdentifier == activeAccountScopeIdentifier else {
                return false
            }
        }
        return replicaBindingGenerationIdentifier
            == activeReplicaBindingGenerationIdentifier
    }

    @BigSyncBackgroundActor
    private func trackingMutationIdentity(
        generation: String?,
        replicaBindingGenerationIdentifier: String?
    ) -> TrackingMutationIdentity {
        if let generation {
            return TrackingMutationIdentity(
                generation: generation,
                replicaBindingGenerationIdentifier:
                    replicaBindingGenerationIdentifier
            )
        }
        return TrackingMutationIdentity(
            generation: UUID().uuidString,
            replicaBindingGenerationIdentifier:
                activeReplicaBindingGenerationIdentifier
        )
    }

    @BigSyncBackgroundActor
    private func trackingMutationIsEligibleForActiveTransport(
        _ entity: SyncedEntity
    ) -> Bool {
        entity.pendingReplicaBindingGenerationIdentifier
            == activeReplicaBindingGenerationIdentifier
    }

    @BigSyncBackgroundActor
    private func transportEligiblePendingEntities(
        _ entities: Results<SyncedEntity>
    ) -> Results<SyncedEntity> {
        guard let activeReplicaBindingGenerationIdentifier else {
            return entities.where {
                $0.pendingReplicaBindingGenerationIdentifier == nil
            }
        }
        return entities.where {
            $0.pendingReplicaBindingGenerationIdentifier
                == activeReplicaBindingGenerationIdentifier
        }
    }

    @BigSyncBackgroundActor
    private func transportEligiblePendingMutations(
        _ mutations: Results<BigSyncPendingMutation>
    ) -> Results<BigSyncPendingMutation> {
        guard let activeReplicaBindingGenerationIdentifier else {
            return mutations.where {
                $0.replicaBindingGenerationIdentifier == nil
            }
        }
        return mutations.where {
            $0.replicaBindingGenerationIdentifier
                == activeReplicaBindingGenerationIdentifier
        }
    }

    @BigSyncBackgroundActor
    func objectIsEligibleForActiveAccount(
        _ object: Object,
        entityType: String
    ) -> Bool {
        guard let propertyName =
                accountScopePropertyByClassName[entityType] else {
            return true
        }
        guard let activeAccountScopeIdentifier else { return false }
        return (object[propertyName] as? String)
            == activeAccountScopeIdentifier
    }

    @BigSyncBackgroundActor
    private func validateInboundAccountScope(
        _ record: CKRecord
    ) throws {
        guard let propertyName =
                accountScopePropertyByClassName[record.recordType] else {
            return
        }
        guard let activeAccountScopeIdentifier else {
            throw RealmSwiftAdapterError.accountScopeUnavailable(
                entityType: record.recordType
            )
        }
        let actual = record[propertyName] as? String
        guard actual == activeAccountScopeIdentifier else {
            throw RealmSwiftAdapterError.accountScopeMismatch(
                entityType: record.recordType,
                expected: activeAccountScopeIdentifier,
                actual: actual
            )
        }
    }

    @BigSyncBackgroundActor
    private func inboundSemanticQuarantine(
        for record: CKRecord,
        error: Error,
        semanticScopeIdentifier: String?,
        importRunIdentifier: String
    ) throws -> BigSyncInboundSemanticQuarantine {
        let encoded = try NSKeyedArchiver.archivedData(
            withRootObject: record,
            requiringSecureCoding: true
        )
        let digest = SHA256.hash(data: encoded).map {
            String(format: "%02x", $0)
        }.joined()
        let deletionFeedLineage: String
        if record.recordChangeTag == nil {
            deletionFeedLineage = inboundSemanticLiveFallbackLineage(
                for: record,
                evidenceDigestHex: digest
            )
        } else {
            deletionFeedLineage = ""
        }
        return makeInboundSemanticQuarantine(
            recordID: record.recordID,
            entityType: record.recordType,
            eventKind: "live",
            compatibilityGeneration:
                (record[cloudKitSynchronizerModelCompatibilityVersionKey]
                    as? NSNumber)?.intValue ?? 0,
            recordChangeTag: record.recordChangeTag,
            deletionFeedLineage: deletionFeedLineage,
            evidenceDigestHex: digest,
            error: error,
            semanticScopeIdentifier: semanticScopeIdentifier,
            importRunIdentifier: importRunIdentifier
        )
    }

    @BigSyncBackgroundActor
    private func inboundSemanticDeletionQuarantine(
        for recordID: CKRecord.ID,
        entityType: String,
        error: Error,
        semanticScopeIdentifier: String?,
        importRunIdentifier: String
    ) -> BigSyncInboundSemanticQuarantine {
        let digest = inboundSemanticFeedLineageDigest(
            domain: "BigSyncInboundDeletionEvidence.v2",
            recordID: recordID
        )
        return makeInboundSemanticQuarantine(
            recordID: recordID,
            entityType: entityType,
            eventKind: "deletion",
            compatibilityGeneration: 0,
            recordChangeTag: nil,
            deletionFeedLineage: digest,
            evidenceDigestHex: digest,
            error: error,
            semanticScopeIdentifier: semanticScopeIdentifier,
            importRunIdentifier: importRunIdentifier
        )
    }

    @BigSyncBackgroundActor
    private func inboundSemanticLiveFallbackLineage(
        for record: CKRecord,
        evidenceDigestHex: String
    ) -> String {
        inboundSemanticFeedLineageDigest(
            domain: "BigSyncInboundLiveFallbackLineage.v1",
            recordID: record.recordID,
            fieldsBeforeRecordIdentity: [record.recordType],
            fieldsAfterRecordIdentity: [evidenceDigestHex]
        )
    }

    @BigSyncBackgroundActor
    private func inboundSemanticFeedLineageDigest(
        domain: String,
        recordID: CKRecord.ID,
        fieldsBeforeRecordIdentity: [String] = [],
        fieldsAfterRecordIdentity: [String] = []
    ) -> String {
        let previousCursor = realmProvider?.persistenceRealm?
            .objects(ServerToken.self).first?.token
        var evidence = Data()
        func appendFramed(_ value: Data) {
            var length = UInt64(value.count).bigEndian
            withUnsafeBytes(of: &length) {
                evidence.append(contentsOf: $0)
            }
            evidence.append(value)
        }
        func appendFramed(_ value: String) {
            appendFramed(Data(value.utf8))
        }
        appendFramed(domain)
        appendFramed(Data([
            UInt8(previousCursor == nil ? 0 : 1)
        ]))
        if let previousCursor {
            appendFramed(previousCursor)
        }
        for field in fieldsBeforeRecordIdentity {
            appendFramed(field)
        }
        appendFramed(recordID.zoneID.ownerName)
        appendFramed(recordID.zoneID.zoneName)
        appendFramed(recordID.recordName)
        for field in fieldsAfterRecordIdentity {
            appendFramed(field)
        }
        return SHA256.hash(data: evidence).map {
            String(format: "%02x", $0)
        }.joined()
    }

    @BigSyncBackgroundActor
    private func makeInboundSemanticQuarantine(
        recordID: CKRecord.ID,
        entityType: String,
        eventKind: String,
        compatibilityGeneration: Int,
        recordChangeTag: String?,
        deletionFeedLineage: String,
        evidenceDigestHex: String,
        error: Error,
        semanticScopeIdentifier: String?,
        importRunIdentifier: String
    ) -> BigSyncInboundSemanticQuarantine {
        let quarantine = BigSyncInboundSemanticQuarantine()
        let accountScopeIdentifier = activeAccountScopeIdentifier ?? ""
        let activationIdentifier =
            activeReplicaBindingGenerationIdentifier
                ?? Self.unboundReplicaActivationIdentifier
        let changeFeedEpoch = realmProvider?.persistenceRealm?.object(
            ofType: RebuildProvenanceState.self,
            forPrimaryKey: RebuildProvenanceState.primaryKeyValue
        )?.epoch ?? 0
        quarantine.lineageID = inboundSemanticLineageID(
            recordID: recordID,
            entityType: entityType,
            eventKind: eventKind,
            compatibilityGeneration: compatibilityGeneration,
            recordChangeTag: recordChangeTag,
            deletionFeedLineage: deletionFeedLineage,
            activationIdentifier: activationIdentifier,
            changeFeedEpoch: changeFeedEpoch,
            accountScopeIdentifier: accountScopeIdentifier
        )
        quarantine.recordName = recordID.recordName
        quarantine.entityType = entityType
        // Quarantine is transport/readiness evidence, so bind it to the
        // already validated import account. A domain record may intentionally
        // be dataset-scoped and carry no account property at all.
        quarantine.accountScopeIdentifier = activeAccountScopeIdentifier
        quarantine.semanticScopeIdentifier = semanticScopeIdentifier
        quarantine.containerIdentifier = activeContainerIdentifier
        quarantine.databaseScopeRawValue = activeDatabaseScopeRawValue
        quarantine.zoneOwnerName = recordID.zoneID.ownerName
        quarantine.zoneName = recordID.zoneID.zoneName
        quarantine.eventKind = eventKind
        quarantine.compatibilityGeneration = compatibilityGeneration
        quarantine.recordChangeTag = recordChangeTag
        quarantine.deletionFeedLineage = deletionFeedLineage
        quarantine.replicaActivationIdentifier = activationIdentifier
        quarantine.changeFeedEpoch = changeFeedEpoch
        quarantine.validationCode = (
            error as? BigSyncInboundSemanticValidationFailure
        )?.bigSyncValidationCode ?? "semantic-validation-failed"
        quarantine.receivedRecordDigestHex = evidenceDigestHex
        quarantine.importRunIdentifier = importRunIdentifier
        quarantine.detectedAt = Date()
        return quarantine
    }

    @BigSyncBackgroundActor
    private func inboundSemanticLineageID(
        recordID: CKRecord.ID,
        entityType: String,
        eventKind: String,
        compatibilityGeneration: Int,
        recordChangeTag: String?,
        deletionFeedLineage: String,
        activationIdentifier: String? = nil,
        changeFeedEpoch: Int? = nil,
        accountScopeIdentifier: String? = nil
    ) -> String {
        let resolvedAccount = accountScopeIdentifier
            ?? activeAccountScopeIdentifier
            ?? ""
        let resolvedActivation = activationIdentifier
            ?? activeReplicaBindingGenerationIdentifier
            ?? Self.unboundReplicaActivationIdentifier
        let resolvedEpoch = changeFeedEpoch
            ?? realmProvider?.persistenceRealm?.object(
                ofType: RebuildProvenanceState.self,
                forPrimaryKey: RebuildProvenanceState.primaryKeyValue
            )?.epoch
            ?? 0
        let lineageFields = [
            "BigSyncInboundSemanticLineage.v3",
            resolvedAccount,
            activeContainerIdentifier,
            String(activeDatabaseScopeRawValue),
            recordID.zoneID.ownerName,
            recordID.zoneID.zoneName,
            recordID.recordName,
            entityType,
            eventKind,
            String(compatibilityGeneration),
            recordChangeTag ?? deletionFeedLineage,
            resolvedActivation,
            String(resolvedEpoch),
        ]
        var framedLineage = Data()
        for field in lineageFields {
            var length = UInt64(field.utf8.count).bigEndian
            withUnsafeBytes(of: &length) {
                framedLineage.append(contentsOf: $0)
            }
            framedLineage.append(Data(field.utf8))
        }
        return SHA256.hash(data: framedLineage).map {
            String(format: "%02x", $0)
        }.joined()
    }

    @BigSyncBackgroundActor
    func syncedEntityIsEligibleForActiveAccount(
        _ syncedEntity: SyncedEntity,
        targetReadSnapshot: Realm? = nil
    ) -> Bool {
        guard accountScopePropertyByClassName[
            syncedEntity.entityType
        ] != nil else { return true }
        guard let objectClass = realmObjectClass(
            name: syncedEntity.entityType
        ), let objectIdentifier = getObjectIdentifier(for: syncedEntity),
        let target = realmProvider?.targetReaderRealmPerSchemaName[
            syncedEntity.entityType
        ], let object = (targetReadSnapshot ?? target).object(
            ofType: objectClass,
            forPrimaryKey: objectIdentifier
        ) else {
            return false
        }
        return objectIsEligibleForActiveAccount(
            object,
            entityType: syncedEntity.entityType
        )
    }

    @BigSyncBackgroundActor
    private func preparedGenerationIsEligibleForActiveTransport(
        recordName: String,
        entityType: String,
        generation: String,
        trackingReadSnapshot: Realm? = nil,
        targetReadSnapshot: Realm? = nil
    ) -> Bool {
        guard let persistenceEntity = (trackingReadSnapshot ?? realmProvider?.persistenceRealm)?.object(
            ofType: SyncedEntity.self,
            forPrimaryKey: recordName
        ), persistenceEntity.entityType == entityType,
        persistenceEntity.pendingGeneration == generation,
        trackingMutationIsEligibleForActiveTransport(
            persistenceEntity
        ) else {
            return false
        }
        // For unscoped models, the tracking row already carries every
        // transport fence needed to acknowledge this prepared generation.
        // The target journal may legitimately have advanced while CloudKit
        // was saving the older record state; acknowledge the old tracking row,
        // then forward the surviving newer journal generation below.
        guard accountScopePropertyByClassName[entityType] != nil else {
            return true
        }
        guard let targetRealm = realmProvider?
            .targetReaderRealmPerSchemaName[entityType] else {
            return false
        }
        let targetReadRealm = targetReadSnapshot ?? targetRealm
        guard let mutation = targetReadRealm.object(
            ofType: BigSyncPendingMutation.self,
            forPrimaryKey: recordName
        ) else {
            return false
        }
        guard mutation.generation == generation else {
            return false
        }
        return pendingMutationIsEligibleForActiveTransport(mutation)
    }

    @BigSyncBackgroundActor
    private func preparedMutationIsCurrentForPreparation(
        recordName: String,
        entityType: String,
        generation: String?,
        trackingReadSnapshot: Realm,
        targetReadSnapshots: inout [String: Realm]
    ) -> Bool {
        guard let target = realmProvider?.targetReaderRealmPerSchemaName[entityType] else { return false }
        let targetSnapshot: Realm
        if let existing = targetReadSnapshots[entityType] {
            targetSnapshot = existing
        } else {
            targetSnapshot = committedRealmReadSnapshot(in: target)
            targetReadSnapshots[entityType] = targetSnapshot
        }
        if targetSnapshot.schema.objectSchema.contains(where: {
            $0.className == BigSyncPendingMutation.className()
        }), let mutation = targetSnapshot.object(ofType: BigSyncPendingMutation.self,
                                                 forPrimaryKey: recordName),
           mutation.generation != generation {
            return false
        }
        guard let generation else { return true }
        return preparedGenerationIsEligibleForActiveTransport(
            recordName: recordName, entityType: entityType, generation: generation,
            trackingReadSnapshot: trackingReadSnapshot, targetReadSnapshot: targetSnapshot)
    }

    /// The owning synchronizer has awaited callback/adapter quiescence and
    /// revalidated its run before calling this synchronous preparation hook.
    /// Unlike unsetCancellation(), it must not open the target Realm, restart
    /// setup, or drain observed journals before migration provenance exists.
    @BigSyncBackgroundActor
    func prepareForFencedMigrationAfterCancellation() throws {
        try Task.checkCancellation()
        isPreparingFencedMigration = true
        cancelSync = false
    }

    @BigSyncBackgroundActor
    public func unsetCancellation() async throws {
        // Normal setup and observers become eligible only after migration
        // preparation has installed the run's recovery/provenance boundary.
        isPreparingFencedMigration = false
        cancelSync = false
        // `waitForCancellation()` also owns a queued bootstrap task. If that
        // task was cancelled before it could install the provider, a normal
        // synchronizer start must restart setup instead of leaving this adapter
        // permanently inert.
        if isSetupInterrupted || realmProvider == nil {
            try await ensureSetup()
        }
        if !observedJournalRecordNames.isEmpty {
            realmChangesSubject.send(())
        }
    }

    @BigSyncBackgroundActor
    // Internal so same-module readiness-boundary extensions (for example the
    // read-only synchronization audit) can share the established setup path.
    // This remains hidden from BigSyncKit clients.
    func ensureSetup() async throws {
        try Task.checkCancellation()
        // A non-nil provider is not sufficient while setup is in progress or
        // failed. Conversely, a completed setup must not be rerun
        // by terminal forwarding because that drain intentionally suppresses
        // delegate wakeups.
        if !isSetupInterrupted, realmProvider != nil {
            return
        }
        if let setupTask {
            try await setupTask.value
            return
        }

        let generation = UUID()
        setupGeneration = generation
        let task = Task(priority: .utility) { @BigSyncBackgroundActor [weak self] in
            guard let self else { return }
            try await performSetup()
        }
        setupTask = task
        do {
            try await task.value
            if setupGeneration == generation {
                setupTask = nil
            }
        } catch {
            if setupGeneration == generation {
                setupTask = nil
            }
            throw error
        }
    }

    @BigSyncBackgroundActor
    private func performSetup() async throws {
        logger.info("QSCloudKitSynchronizer >> Setup synchronization...")
        //        debugPrint("# setup() ...")
        // Setup can be retried after cancellation or a cache reset. Tear down
        // any prior notification graph so retries never accumulate
        // duplicate Realm observers or debounced processors. Readiness remains
        // interrupted until every setup step, including journal forwarding,
        // succeeds.
        isSetupInterrupted = true
        invalidateTokens()
        try validateUniqueTrackedEntityOwnership()
        let provider = try await RealmProvider(
            persistenceConfiguration: persistenceRealmConfiguration,
            targetConfigurations: targetRealmConfigurations
        )
        self.realmProvider = provider
        let realmProvider = provider

        guard let persistenceRealm = realmProvider.persistenceRealm else {
            try Task.checkCancellation()
            throw RealmSwiftAdapterError.setupUnavailable
        }
        // An empty user Realm is still initialized. Without this durable marker,
        // empty databases repeated the full initial scan on every launch.
        let recoveryMarkerIDs = mutationJournalRecoveryMarkerIDs()
        let needsMutationJournalRecovery = needsMutationJournalRecovery(
            in: persistenceRealm,
            markerIDs: recoveryMarkerIDs
        )
        if needsMutationJournalRecovery {
            // The marker signature changes when synchronized object types or
            // exclusions change. Retire tracking metadata that the current
            // adapter no longer owns before deciding whether initial setup is
            // empty. These are local bookkeeping rows, not CloudKit tombstones.
            try await reconcilePersistedTrackingOwnership(
                in: persistenceRealm
            )
        }

        let pendingStates = [
            SyncedEntityState.new.rawValue,
            SyncedEntityState.changed.rawValue,
            SyncedEntityState.deletedLocally.rawValue,
        ]
        let entitiesMissingGeneration = persistenceRealm.objects(SyncedEntity.self)
            .where { $0.state.in(pendingStates) && $0.pendingGeneration == nil }
        // Assigning a generation removes the row from this live query.
        // Snapshot primary keys first, then resolve each row inside the
        // transaction so Realm never mutates a collection while its fast
        // enumerator is active.
        let identifiersMissingGeneration = entitiesMissingGeneration
            .map(\.identifier)
        if !identifiersMissingGeneration.isEmpty {
            try await persistenceRealm.asyncWritePreservingOwnership {
                for identifier in identifiersMissingGeneration {
                    guard let entity = persistenceRealm.object(
                        ofType: SyncedEntity.self,
                        forPrimaryKey: identifier
                    ), entity.pendingGeneration == nil,
                       pendingStates.contains(entity.state),
                       isOwnedEntityType(entity.entityType) else {
                        continue
                    }
                    entity.setPendingMutation(
                        generation: UUID().uuidString,
                        replicaBindingGenerationIdentifier:
                            entity
                                .pendingReplicaBindingGenerationIdentifier
                    )
                }
            }
        }

        let rebuildState = persistenceRealm.object(
            ofType: RebuildProvenanceState.self,
            forPrimaryKey: RebuildProvenanceState.primaryKeyValue
        )
        // Broad object discovery belongs exclusively to the synchronizer's
        // explicit `.initialImport` migration. A schema/exclusion change,
        // account replacement, or tracking loss cannot infer new user intent
        // from the mere continued existence of a target object.
        let skipsBroadDiscovery = rebuildState?.isActive == true
        let syncEmpty = persistenceRealm.objects(SyncedEntity.self).isEmpty
        // A reset is server-first. It must not turn all surviving target
        // objects into `.new` before the nil-token CloudKit bootstrap has had
        // an opportunity to import remote records and deletions.
        let needsInitialSetup = syncEmpty && needsMutationJournalRecovery && !skipsBroadDiscovery

        if needsInitialSetup {
            // Reset/setup failures are synchronization failures. Continuing
            // would make an unprepared adapter look like an empty data set.
            try await modelAdapterDelegate?.needsInitialSetup()
        }

        guard let targetReaderRealms = realmProvider.targetReaderRealms else {
            try Task.checkCancellation()
            throw RealmSwiftAdapterError.setupUnavailable
        }

#if DEBUG
        if !Self.shouldSkipDebugDummySetup {
        // Create a dummy record for each Realm type that has no data.
        // Check and write against the same writer realm, and only process each schema once.
        var processedDummySchemas = Set<String>()
        for targetReaderRealm in targetReaderRealms {
            for schema in targetReaderRealm.schema.objectSchema where !excludedClassNames.contains(schema.className) {
                guard !processedDummySchemas.contains(schema.className) else { continue }
                processedDummySchemas.insert(schema.className)
                guard let objectClass = self.realmObjectClass(name: schema.className) else { continue }
                await { @RealmBackgroundActor in
                    do {
                        guard let targetWriterRealm = realmProvider.targetWriterRealmPerSchemaName[schema.className] else { return }
                        let writerTypedCount: Int = targetWriterRealm
                            .objects(objectClass)
                            .count
                        if writerTypedCount == 0 {
                            try targetWriterRealm.write {
                                let dummy = objectClass.init()
                                if let softDeletable = dummy as? SoftDeletable {
                                    softDeletable.isDeleted = true
                                }
                                targetWriterRealm.add(dummy, update: .modified)
                                let primaryKey = objectClass.primaryKey() ?? objectClass.sharedSchema()?.primaryKeyProperty?.name
                                if let primaryKey {
                                    let dummyID = "\(schema.className).\(Self.getTargetObjectStringIdentifier(for: dummy, usingPrimaryKey: primaryKey))"
                                    dummyRecordIdentifiers.insert(dummyID)
                                    ()
                                } else {
                                    ()
                                }
                            }
                        }
                    } catch {
                        ()
                    }
                }()
            }
        }
        }
#endif

        for targetReaderRealm in targetReaderRealms {
            for schema in targetReaderRealm.schema.objectSchema where !excludedClassNames.contains(schema.className) {
                guard let objectClass = self.realmObjectClass(name: schema.className) else {
                    continue
                }
                guard objectClass.conforms(to: SoftDeletable.self) else {
                    fatalError("\(objectClass.className()) must conform to SoftDeletable in order to sync with iCloud via BigSyncKit")
                }
                guard objectClass.conforms(to: ChangeMetadataRecordable.self) else {
                    fatalError("\(objectClass.className()) must conform to ChangeMetadataRecordable in order to sync with iCloud via BigSyncKit")
                }
                if let transportType = objectClass
                    as? BigSyncStringEncodedIntegerModel.Type {
                    let scalarIntegerNames = Set(
                        schema.properties
                            .filter {
                                $0.type == .int
                                    && !$0.isArray
                                    && !$0.isSet
                                    && !$0.isMap
                            }
                            .map(\.name)
                    )
                    let invalidNames = transportType
                        .bigSyncStringEncodedIntegerPropertyNames
                        .subtracting(scalarIntegerNames)
                    guard invalidNames.isEmpty else {
                        fatalError(
                            "\(objectClass.className()) declares non-scalar integer CloudKit transport properties: \(invalidNames.sorted())"
                        )
                    }
                }

            }
        }

        // Install observation before the final journal drain. Writes do not depend
        // on the observer for durability, but this ordering avoids adding debounce
        // latency to a mutation committed while setup is finishing.
        observeRealmChanges()

        if needsInitialSetup {
            beforeInitialSetup?()
            try await updateCreatedAndModified(notifyDelegate: false)
            try await markMutationJournalRecoveryComplete(
                in: persistenceRealm,
                markerIDs: recoveryMarkerIDs
            )
        } else if needsMutationJournalRecovery && !skipsBroadDiscovery {
            // A new schema/exclusion signature records ownership only. Existing
            // target objects become upload work solely through their durable
            // mutation journal, never through a later whole-Realm scan.
            try await updateCreatedAndModified(notifyDelegate: false)
            try await markMutationJournalRecoveryComplete(
                in: persistenceRealm,
                markerIDs: recoveryMarkerIDs
            )
        } else {
            // Normal launches touch only the durable record-level journal.
            try await updateCreatedAndModified(notifyDelegate: false)
        }

        updateHasChanges(realm: persistenceRealm)
        isSetupInterrupted = false

        //        if hasChanges {
        //            Task { @BigSyncBackgroundActor in
        //                await modelAdapterDelegate?.hasChangesToUpload()
        //            }
        //        }
    }

    private func validateUniqueTrackedEntityOwnership() throws {
        var ownedEntityTypes = Set<String>()
        for configuration in targetRealmConfigurations {
            let entityTypes = Set(
                (configuration.objectTypes ?? []).map { $0.className() }
            ).subtracting(excludedClassNames)
            for entityType in entityTypes {
                guard ownedEntityTypes.insert(entityType).inserted else {
                    throw RealmSwiftAdapterError.duplicateTrackedEntityType(
                        entityType: entityType
                    )
                }
            }
        }
    }

    private var ownedEntityTypeNames: Set<String> {
        Set(modelTypes.keys).subtracting(excludedClassNames)
    }

    private func isOwnedEntityType(_ entityType: String) -> Bool {
        modelTypes[entityType] != nil
            && !excludedClassNames.contains(entityType)
    }

    @BigSyncBackgroundActor
    private func reconcilePersistedTrackingOwnership(
        in persistenceRealm: Realm
    ) async throws {
        let ownedEntityTypes = ownedEntityTypeNames
        let staleEntityIdentifiers: [String] = Array(
            persistenceRealm.objects(SyncedEntity.self)
        )
            .compactMap { entity in
                ownedEntityTypes.contains(entity.entityType)
                    ? nil
                    : entity.identifier
            }
        guard !staleEntityIdentifiers.isEmpty else { return }

        let staleIdentifierSet = Set(staleEntityIdentifiers)
        try await persistenceRealm.asyncWritePreservingOwnership {
            try Task.checkCancellation()
            guard !cancelSync else { throw CancellationError() }

            // PendingRelationship has no primary key, so resolve the current
            // relationship set inside the same transaction that removes its
            // retired origin tracking rows.
            let staleRelationships = Array(
                persistenceRealm.objects(PendingRelationship.self)
            ).filter { relationship in
                guard let ownerIdentifier = relationship.forSyncedEntity?
                    .identifier else {
                    return true
                }
                return staleIdentifierSet.contains(ownerIdentifier)
            }
            persistenceRealm.delete(staleRelationships)

            for identifier in staleEntityIdentifiers {
                guard let entity = persistenceRealm.object(
                    ofType: SyncedEntity.self,
                    forPrimaryKey: identifier
                ), !ownedEntityTypes.contains(entity.entityType) else {
                    continue
                }
                persistenceRealm.delete(entity)
            }
        }
        logger.info(
            "QSCloudKitSynchronizer >> Retired \(staleEntityIdentifiers.count) tracking records for unowned model types"
        )
    }

    @BigSyncBackgroundActor
    private func mutationJournalRecoveryMarkerIDs() -> Set<String> {
        Set(targetRealmConfigurations.map { configuration in
            let realmIdentity: String
            if let fileURL = configuration.fileURL {
                realmIdentity = fileURL.standardizedFileURL.path
            } else if let inMemoryIdentifier = configuration.inMemoryIdentifier {
                realmIdentity = "memory:\(inMemoryIdentifier)"
            } else {
                realmIdentity = "default"
            }
            let synchronizedTypeNames = (configuration.objectTypes ?? [])
                .map { $0.className() }
                .filter { !excludedClassNames.contains($0) }
                .sorted()
                .joined(separator: ",")
            let component =
                "\(realmIdentity)|schema:\(configuration.schemaVersion)|\(synchronizedTypeNames)"
            let digest = SHA256.hash(data: Data(component.utf8))
                .map { String(format: "%02x", $0) }
                .joined()
            return Self.mutationJournalRecoveryEntityTypePrefix + digest
        })
    }

    private func needsMutationJournalRecovery(
        in persistenceRealm: Realm,
        markerIDs: Set<String>
    ) -> Bool {
        markerIDs.contains { markerID in
            persistenceRealm.object(
                ofType: SyncedEntityType.self,
                forPrimaryKey: markerID
            )?.recoveryVersion != Self.mutationJournalRecoveryVersion
        }
    }

    @BigSyncBackgroundActor
    private func markMutationJournalRecoveryComplete(
        in persistenceRealm: Realm,
        markerIDs: Set<String>
    ) async throws {
        try await persistenceRealm.asyncWritePreservingOwnership {
            for markerID in markerIDs {
                let state = persistenceRealm.object(
                    ofType: SyncedEntityType.self,
                    forPrimaryKey: markerID
                ) ?? SyncedEntityType(entityType: markerID)
                state.recoveryVersion = Self.mutationJournalRecoveryVersion
                persistenceRealm.add(state, update: .modified)
            }
        }
    }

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
    private func observeRealmChanges() {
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
    private func operationLifecycleValidator() -> (@BigSyncBackgroundActor @Sendable () throws -> Void) {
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
    private func pendingMutationSnapshots(
        for recordNames: some Sequence<String>,
        in realm: Realm
    ) -> [BigSyncPendingMutationSnapshot] {
        let snapshot = committedRealmReadSnapshot(in: realm)
        return recordNames.compactMap { recordName in
            guard let mutation = snapshot.object(
                ofType: BigSyncPendingMutation.self,
                forPrimaryKey: recordName
            ) else { return nil }
            return pendingMutationSnapshot(mutation, in: snapshot)
        }
    }

    private func pendingMutationSnapshot(
        _ mutation: BigSyncPendingMutation,
        in realm: Realm
    ) -> BigSyncPendingMutationSnapshot {
        BigSyncPendingMutationSnapshot(
            recordName: mutation.recordName,
            entityType: mutation.entityType,
            objectIdentifier: mutation.objectIdentifier,
            accountScopeIdentifier: mutation.accountScopeIdentifier,
            replicaBindingGenerationIdentifier:
                mutation.replicaBindingGenerationIdentifier,
            generation: mutation.generation,
            changedAt: mutation.changedAt,
            isDeletion: pendingMutationTargetsDeletedObject(mutation, in: realm)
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
    private func updateCreatedAndModified(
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
    private func forwardPendingMutations(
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
                pending.append(
                    pendingMutationSnapshot(
                        mutations[index],
                        in: committedTarget
                    )
                )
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
    private func forwardPendingMutations(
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
                let currentMutations: [BigSyncPendingMutationSnapshot] =
                    chunk.compactMap { mutation in
                        guard let current = committedTarget.object(
                            ofType: BigSyncPendingMutation.self,
                            forPrimaryKey: mutation.recordName
                        ) else { return nil }
                        return pendingMutationSnapshot(
                            current,
                            in: committedTarget
                        )
                    }
#if DEBUG
                traceJournalForwarding(
                    "tracking-live-snapshot operation=\(traceOperation) count=\(currentMutations.count)"
                )
#endif
                try validateOwner()
                for mutation in currentMutations {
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
                           (mutation.isDeletion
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
                        modified: !mutation.isDeletion,
                        deleted: mutation.isDeletion,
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

    public func hasRealmObjectClass(name: String) -> Bool {
        return modelTypes.keys.contains(name)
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
        let prefix = entityType + "."
        guard recordName.hasPrefix(prefix) else { return nil }
        let objectIdentifier = String(recordName.dropFirst(prefix.count))
        guard !objectIdentifier.isEmpty else { return nil }
        return getObjectIdentifier(
            stringObjectId: objectIdentifier,
            entityType: entityType
        )
    }

    func getObjectIdentifier(stringObjectId: String, entityType: String) -> Any? {
        guard let schema = self.realmObjectClass(name: entityType)?.sharedSchema(),
              let keyType = schema.primaryKeyProperty?.type else {
            return nil
        }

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

    public func hasChanges(record: CKRecord, object: Object) -> Bool {
        !serverDifferencePropertyNames(record: record, object: object).isEmpty
    }

    func serverDifferencePropertyNames(
        record: CKRecord,
        object: Object
    ) -> [String] {
        let objectProperties = object.objectSchema.properties
        var differences = [String]()

        let skippedKeys: Set<String>
        if let skippable = object as? SyncSkippablePropertiesModel {
            skippedKeys = skippable.skipSyncingProperties() ?? []
        } else {
            skippedKeys = []
        }

        for property in objectProperties where !skippedKeys.contains(property.name) {
            let key = property.name

            // Skip the primary key
            if key == object.objectSchema.primaryKeyProperty?.name {
                continue
            }

            let newValue = record[key]
            let existingValue = object[key]

            let propertyChanged = {
                func existingCollectionIsEmpty() -> Bool {
                    if let collection = existingValue as? RLMSwiftCollectionBase {
                        return collection._rlmCollection.count == 0
                    }
                    if property.isMap {
                        switch property.type {
                        case .int:
                            return (existingValue as? RealmSwift.Map<String, Int>)?.count == 0
                        case .string:
                            return (existingValue as? RealmSwift.Map<String, String>)?.count == 0
                        case .bool:
                            return (existingValue as? RealmSwift.Map<String, Bool>)?.count == 0
                        case .float:
                            return (existingValue as? RealmSwift.Map<String, Float>)?.count == 0
                        case .double:
                            return (existingValue as? RealmSwift.Map<String, Double>)?.count == 0
                        case .data:
                            return (existingValue as? RealmSwift.Map<String, Data>)?.count == 0
                        case .date:
                            return (existingValue as? RealmSwift.Map<String, Date>)?.count == 0
                        case .UUID:
                            return (existingValue as? RealmSwift.Map<String, UUID>)?.count == 0
                        default:
                            return false
                        }
                    }
                    return false
                }

                // Handle one side being nil first
                guard !(newValue == nil && existingValue == nil) else {
                    return false
                }
                if newValue == nil,
                   (property.isArray || property.isSet || property.isMap),
                   existingCollectionIsEmpty() {
                    // Empty Realm collections are intentionally represented by
                    // an absent CloudKit field.
                    return false
                }
                if (newValue == nil && existingValue != nil) || (newValue != nil && existingValue == nil) {
                    return true
                }

                if property.type == .object,
                   !property.isArray,
                   !property.isSet,
                   let expectedEntityType = property.objectClassName,
                   let existingObject = existingValue as? Object,
                   let primaryKey = type(of: existingObject).primaryKey()
                    ?? existingObject.objectSchema.primaryKeyProperty?.name {
                    let targetIdentifier = Self.getTargetObjectStringIdentifier(
                        for: existingObject,
                        usingPrimaryKey: primaryKey
                    )
                    let expectedRecordName = "\(expectedEntityType).\(targetIdentifier)"
                    if let recordName = newValue as? String {
                        return recordName != expectedRecordName
                    }
                    if let reference = newValue as? CKRecord.Reference {
                        return reference.recordID.zoneID != zoneID
                            || reference.recordID.recordName != expectedRecordName
                    }
                    return true
                }

                if let newValue = newValue as? CKRecord.Reference {
                    guard let expectedEntityType = property.objectClassName,
                          let newObjectIdentifier = objectIdentifier(
                            from: newValue,
                            expectedEntityType: expectedEntityType,
                            expectedZoneID: zoneID
                          ) else {
                        // Let the throwing decoder reject the malformed
                        // relationship rather than trapping during this cheap
                        // change-detection pass.
                        return true
                    }

                    if let existingValue = existingValue as? String {
                        return existingValue != newObjectIdentifier
                    }
                } else if let newValue = newValue as? CKAsset {
                    if let fileURL = newValue.fileURL,
                       let newData = NSData(contentsOf: fileURL),
                       let existingData = existingValue as? NSData {
                        return newData != existingData
                    }
                }

                if property.isSet {
                    switch property.type {
                    case .object:
                        guard let newValue = newValue as? [String],
                              let existingValue = existingValue as? RLMSwiftCollectionBase,
                              let expectedEntityType = property.objectClassName else {
                            return true
                        }
                        let existingRecordNames = (0..<existingValue._rlmCollection.count)
                            .compactMap { existingValue._rlmCollection[$0] as? Object }
                            .map { linkedObject -> String in
                                let primaryKey = type(of: linkedObject).primaryKey()
                                    ?? linkedObject.objectSchema.primaryKeyProperty!.name
                                return "\(expectedEntityType).\(Self.getTargetObjectStringIdentifier(for: linkedObject, usingPrimaryKey: primaryKey))"
                            }
                        return Set(newValue) != Set(existingRecordNames)
                    case .int:
                        guard let newValue = newValue as? [Int], let existingValue = existingValue as? RealmSwift.MutableSet<Int> else { return true }
                        return Set(newValue) != Set(existingValue)
                    case .string:
                        guard let newValue = newValue as? [String], let existingValue = existingValue as? RealmSwift.MutableSet<String> else { return true }
                        return !BigSyncStringIdentity.unorderedValuesEqual(newValue, existingValue)
                    case .bool:
                        guard let newValue = newValue as? [Bool], let existingValue = existingValue as? RealmSwift.MutableSet<Bool> else { return true }
                        return Set(newValue) != Set(existingValue)
                    case .float:
                        guard let newValue = newValue as? [Float], let existingValue = existingValue as? RealmSwift.MutableSet<Float> else { return true }
                        return Set(newValue) != Set(existingValue)
                    case .double:
                        guard let newValue = newValue as? [Double], let existingValue = existingValue as? RealmSwift.MutableSet<Double> else { return true }
                        return Set(newValue) != Set(existingValue)
                    case .data:
                        guard let newValue = newValue as? [Data], let existingValue = existingValue as? RealmSwift.MutableSet<Data> else { return true }
                        return Set(newValue) != Set(existingValue)
                    case .date:
                        guard let newValue = newValue as? [Date], let existingValue = existingValue as? RealmSwift.MutableSet<Date> else { return true }
                        let sortedNew = Set(newValue).sorted()
                        let sortedExisting = Array(existingValue).sorted()
                        guard sortedNew.count == sortedExisting.count else { return true }
                        return zip(sortedNew, sortedExisting).contains { abs($0.timeIntervalSince($1)) >= 0.001 }
                    case .UUID:
                        guard let newValue = newValue as? [String], let existingValue = existingValue as? RealmSwift.MutableSet<UUID> else { return true }
                        let decoded = newValue.compactMap(UUID.init(uuidString:))
                        guard decoded.count == newValue.count else { return true }
                        return Set(decoded) != Set(existingValue)
                    default:
                        break
                    }
                } else if property.isArray {
                    switch property.type {
                    case .object:
                        guard let newValue = newValue as? [String],
                              let existingValue = existingValue as? RLMSwiftCollectionBase,
                              let expectedEntityType = property.objectClassName else {
                            return true
                        }
                        let existingRecordNames = (0..<existingValue._rlmCollection.count)
                            .compactMap { existingValue._rlmCollection[$0] as? Object }
                            .map { linkedObject -> String in
                                let primaryKey = type(of: linkedObject).primaryKey()
                                    ?? linkedObject.objectSchema.primaryKeyProperty!.name
                                return "\(expectedEntityType).\(Self.getTargetObjectStringIdentifier(for: linkedObject, usingPrimaryKey: primaryKey))"
                            }
                        return newValue != existingRecordNames
                    case .int:
                        guard let newValue = newValue as? [Int], let existingValue = existingValue as? RealmSwift.List<Int> else { return true }
                        return newValue != Array(existingValue)
                    case .string:
                        guard let newValue = newValue as? [String] else {
                            return true
                        }
                        if let existingValue =
                            existingValue as? RealmSwift.List<String> {
                            return !BigSyncStringIdentity.orderedValuesEqual(newValue, existingValue)
                        }
                        if let existingValue =
                            existingValue as? RealmSwift.List<URL> {
                            return !BigSyncStringIdentity.orderedValuesEqual(
                                newValue, existingValue.lazy.map(\.absoluteString)
                            )
                        }
                        return true
                    case .bool:
                        guard let newValue = newValue as? [Bool], let existingValue = existingValue as? RealmSwift.List<Bool> else { return true }
                        return newValue != Array(existingValue)
                    case .float:
                        guard let newValue = newValue as? [Float], let existingValue = existingValue as? RealmSwift.List<Float> else { return true }
                        return newValue != Array(existingValue)
                    case .double:
                        guard let newValue = newValue as? [Double], let existingValue = existingValue as? RealmSwift.List<Double> else { return true }
                        return newValue != Array(existingValue)
                    case .data:
                        guard let newValue = newValue as? [Data], let existingValue = existingValue as? RealmSwift.List<Data> else { return true }
                        return newValue != Array(existingValue)
                    case .date:
                        guard let newValue = newValue as? [Date], let existingValue = existingValue as? RealmSwift.List<Date> else { return true }
                        guard newValue.count == existingValue.count else { return true }
                        return zip(newValue, existingValue).contains { abs($0.timeIntervalSince($1)) >= 0.001 }
                    case .UUID:
                        guard let newValue = newValue as? [String], let existingValue = existingValue as? RealmSwift.List<UUID> else { return true }
                        let decoded = newValue.compactMap(UUID.init(uuidString:))
                        guard decoded.count == newValue.count else { return true }
                        return decoded != Array(existingValue)
                    default:
                        break
                    }
                } else if property.isMap {
                    guard let result = decodedCloudKitMap(newValue) else {
                        logger.warning("QSCloudKitSynchronizer >> Found unexpected property value: \(newValue)")
                        return true
                    }
                    switch property.type {
                    case .int:
                        guard let newValue = result as? [String: Int], let existingValue = existingValue as? RealmSwift.Map<String, Int> else { return true }
                        return !BigSyncStringIdentity.mappedScalarValuesEqual(
                            newValue, existingValue.lazy.map { (key: $0.key, value: $0.value) }
                        )
                    case .string:
                        guard let newValue = result as? [String: String], let existingValue = existingValue as? RealmSwift.Map<String, String> else { return true }
                        return !BigSyncStringIdentity.mappedValuesEqual(
                            newValue, existingValue.lazy.map { (key: $0.key, value: $0.value) }
                        )
                    case .bool:
                        guard let newValue = result as? [String: Bool], let existingValue = existingValue as? RealmSwift.Map<String, Bool> else { return true }
                        return !BigSyncStringIdentity.mappedScalarValuesEqual(
                            newValue, existingValue.lazy.map { (key: $0.key, value: $0.value) }
                        )
                    case .float:
                        guard let newValue = result as? [String: Float], let existingValue = existingValue as? RealmSwift.Map<String, Float> else { return true }
                        return !BigSyncStringIdentity.mappedScalarValuesEqual(
                            newValue, existingValue.lazy.map { (key: $0.key, value: $0.value) }
                        )
                    case .double:
                        guard let newValue = result as? [String: Double], let existingValue = existingValue as? RealmSwift.Map<String, Double> else { return true }
                        return !BigSyncStringIdentity.mappedScalarValuesEqual(
                            newValue, existingValue.lazy.map { (key: $0.key, value: $0.value) }
                        )
                    case .date:
                        guard let newValue = result as? [String: Date], let existingValue = existingValue as? RealmSwift.Map<String, Date> else { return true }
                        guard newValue.count == existingValue.count else { return true }
                        for (key, value) in newValue {
                            guard let existingDate = existingValue[key],
                                  abs(value.timeIntervalSince(existingDate)) < 0.001 else {
                                return true
                            }
                        }
                        return false
                    case .UUID:
                        guard let newValue = result as? [String: String], let existingValue = existingValue as? RealmSwift.Map<String, UUID> else { return true }
                        var decoded = [String: UUID]()
                        for (key, value) in newValue {
                            guard let uuid = UUID(uuidString: value) else { return true }
                            decoded[key] = uuid
                        }
                        return !BigSyncStringIdentity.mappedScalarValuesEqual(
                            decoded, existingValue.lazy.map { (key: $0.key, value: $0.value) }
                        )
                    case .data:
                        guard let newValue = result as? [String: Data], let existingValue = existingValue as? RealmSwift.Map<String, Data> else { return true }
                        return !BigSyncStringIdentity.mappedScalarValuesEqual(
                            newValue, existingValue.lazy.map { (key: $0.key, value: $0.value) }
                        )
                    default:
                        break
                    }
                } else {
                    switch property.type {
                    case .int:
                        if usesStringEncodedIntegerTransport(
                            propertyName: property.name,
                            object: object
                        ) {
                            guard let newValue = BigSyncStringEncodedIntegerCodec
                                .decode(newValue),
                                  let existingNumber = existingValue
                                    as? NSNumber else {
                                return true
                            }
                            return newValue != existingNumber.int64Value
                        }
                        guard let newValue = newValue as? Int, let existingValue = existingValue as? Int else { return true }
                        return newValue != existingValue
                    case .string:
                        guard let newValue = newValue as? String, let existingValue = existingValue as? String else { return true }
                        return !BigSyncStringIdentity.equal(newValue, existingValue)
                    case .bool:
                        guard let newValue = newValue as? Bool, let existingValue = existingValue as? Bool else { return true }
                        return newValue != existingValue
                    case .float:
                        guard let newValue = newValue as? Float, let existingValue = existingValue as? Float else { return true }
                        return newValue != existingValue
                    case .double:
                        guard let newValue = newValue as? Double, let existingValue = existingValue as? Double else { return true }
                        return newValue != existingValue
                    case .data:
                        guard let newValue = newValue as? Data, let existingValue = existingValue as? Data else { return true }
                        return newValue != existingValue
                    case .date:
                        guard let newValue = newValue as? Date, let existingValue = existingValue as? Date else { return true }
                        // Realm and CloudKit persist dates at millisecond
                        // precision even though Foundation exposes a finer
                        // grained value.
                        return abs(newValue.timeIntervalSince(existingValue))
                            >= 0.001
                    case .UUID:
                        guard let newValue = newValue as? String, let newUUID = UUID(uuidString: newValue), let existingValue = existingValue as? UUID else { return true }
                        return newUUID != existingValue
                    default:
                        break
                    }
                }

                logger.warning("QSCloudKitSynchronizer >> Found unexpected property value: \(newValue)")
                return true
            }()
            if propertyChanged {
                differences.append(key)
            }
        }
        return differences
    }

    @BigSyncBackgroundActor
    func applyChanges(
        in record: CKRecord,
        to object: Object,
        syncedEntityID: String,
        syncedEntityState: SyncedEntityState,
        entityType: String,
        isNewlyCreatedReceiver: Bool,
        acceptsServerSnapshot: Bool = false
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
                            recordChanges[property.name] = asset.fileURL.flatMap {
                                NSData(contentsOf: $0)
                            } ?? NSNull()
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
    private enum TransportedFieldTraversal {
        case incoming(skippedKeys: Set<String>)
        case comparison
    }

    /// Shares transport exclusions and released omission rules only. Conflict
    /// admission, capability checks and accepted-baseline transactions remain
    /// with the callers; every present/nil-or-empty field uses the same codec.
    private static func applyTransportedFields(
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

    private static func applyChange(
        adapter: RealmSwiftAdapter?,
        property: Property, record: CKRecord, object: Object,
        syncedEntityIdentifier: String,
        pendingRelationships: inout [PendingRelationshipRequest]
    ) throws {
        let zoneID = adapter?.zoneID ?? record.recordID.zoneID
        let key = property.name
        if key == object.objectSchema.primaryKeyProperty!.name {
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
        func requireArray<Element>(
            _ type: Element.Type,
            expected: String
        ) throws -> [Element] {
            guard let result = value as? [Element] else {
                throw malformed(expected)
            }
            return result
        }
        // Object maps have no wire format or keyed deferred-relationship
        // representation. Reject them even when the field is absent: an empty
        // list/set intent would later take the to-one assignment path for a map.
        if property.isMap && property.type == .object {
            throw malformed("a supported scalar Realm map")
        }
        if (property.isSet || property.isArray || property.isMap),
           !record.allKeys().contains(key) {
            // Full zone-change fetches use desiredKeys == nil, so an absent
            // collection field is the CloudKit representation of an empty
            // collection. Realm collections cannot be assigned nil.
            if property.type == .object {
                guard property.objectClassName != nil else {
                    throw malformed("a Realm relationship type")
                }
                // Replace any older deferred relationship with an explicit
                // empty intent. Clearing only the target object would leave a
                // prior missing-target request able to replay later.
                appendPendingRelationship(
                    name: property.name,
                    syncedEntityID: syncedEntityIdentifier,
                    targetIdentifiers: [],
                    record: record,
                    to: &pendingRelationships
                )
                return
            }
            clearCollection(property: property, on: object)
            return
        }

        // List/Set support forked from IceCream: https://github.com/caiyue1993/IceCream/blob/master/IceCream/Classes/CKRecordRecoverable.swift
        var recordValue: Any?
        if property.isSet {
            switch property.type {
            case .int:
                let value = try requireArray(Int.self, expected: "an array of integers")
                var set = Set<Int>()
                try value.forEach {
                    try Task.checkCancellation()
                    set.insert($0)
                }
                recordValue = set
            case .string:
                let value = try requireArray(String.self, expected: "an array of strings")
                // Let Realm deduplicate the validated array by stored identity.
                // Swift Set<String> would first collapse byte-distinct Unicode
                // spellings. The common assignment below checks cancellation.
                recordValue = value
            case .bool:
                let value = try requireArray(Bool.self, expected: "an array of booleans")
                var set = Set<Bool>()
                try value.forEach {
                    try Task.checkCancellation()
                    set.insert($0)
                }
                recordValue = set
            case .float:
                let value = try requireArray(Float.self, expected: "an array of floats")
                var set = Set<Float>()
                try value.forEach {
                    try Task.checkCancellation()
                    set.insert($0)
                }
                recordValue = set
            case .double:
                let value = try requireArray(Double.self, expected: "an array of doubles")
                var set = Set<Double>()
                try value.forEach {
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
            case .object:
                // Save relationship to be applied after all records have been downloaded and persisted
                // to ensure target of the relationship has already been created
                guard let expectedEntityType = property.objectClassName else {
                    throw malformed("a Realm relationship type")
                }
                var targetIdentifiers = [String]()
                if let value = value as? [String] {
                    for recordName in value {
                        try Task.checkCancellation()
                        guard let objectIdentifier = objectIdentifier(
                            fromCloudKitRecordName: recordName,
                            expectedEntityType: expectedEntityType
                        ) else { throw malformed("an array of CloudKit record names") }
                        targetIdentifiers.append(objectIdentifier)
                    }
                } else if let value = value as? [CKRecord.Reference] {
                    for reference in value {
                        try Task.checkCancellation()
                        guard let objectIdentifier = objectIdentifier(
                            from: reference,
                            expectedEntityType: expectedEntityType,
                            expectedZoneID: zoneID
                        ) else { throw malformed("an array of CloudKit references") }
                        targetIdentifiers.append(objectIdentifier)
                    }
                } else {
                    throw malformed("an array of CloudKit references or record names")
                }
                appendPendingRelationship(
                    name: property.name,
                    syncedEntityID: syncedEntityIdentifier,
                    targetIdentifiers: targetIdentifiers,
                    record: record,
                    to: &pendingRelationships
                )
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
                let list = List<Int>()
                for item in value {
                    try Task.checkCancellation()
                    list.append(item)
                }
                recordValue = list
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
                let value = try requireArray(Bool.self, expected: "an array of booleans")
                let list = List<Bool>()
                for item in value {
                    try Task.checkCancellation()
                    list.append(item)
                }
                recordValue = list
            case .float:
                let value = try requireArray(Float.self, expected: "an array of floats")
                let list = List<Float>()
                for item in value {
                    try Task.checkCancellation()
                    list.append(item)
                }
                recordValue = list
            case .double:
                let value = try requireArray(Double.self, expected: "an array of doubles")
                let list = List<Double>()
                for item in value {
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
            case .object:
                // Save relationship to be applied after all records have been downloaded and persisted
                // to ensure target of the relationship has already been created
                guard let expectedEntityType = property.objectClassName else {
                    throw malformed("a Realm relationship type")
                }
                var targetIdentifiers = [String]()
                if let value = value as? [String] {
                    for recordName in value {
                        try Task.checkCancellation()
                        guard let objectIdentifier = objectIdentifier(
                            fromCloudKitRecordName: recordName,
                            expectedEntityType: expectedEntityType
                        ) else { throw malformed("an array of CloudKit record names") }
                        targetIdentifiers.append(objectIdentifier)
                    }
                } else if let value = value as? [CKRecord.Reference] {
                    for reference in value {
                        try Task.checkCancellation()
                        guard let objectIdentifier = objectIdentifier(
                            from: reference,
                            expectedEntityType: expectedEntityType,
                            expectedZoneID: zoneID
                        ) else { throw malformed("an array of CloudKit references") }
                        targetIdentifiers.append(objectIdentifier)
                    }
                } else {
                    throw malformed("an array of CloudKit references or record names")
                }
                appendPendingRelationship(
                    name: property.name,
                    syncedEntityID: syncedEntityIdentifier,
                    targetIdentifiers: targetIdentifiers,
                    record: record,
                    to: &pendingRelationships
                )
                return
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
                    valuesAreValid = result.values.allSatisfy { $0 is String }
                case .bool:
                    valuesAreValid = result.values.allSatisfy { $0 is Bool }
                case .float:
                    valuesAreValid = result.values.allSatisfy { $0 is Float }
                case .double:
                    valuesAreValid = result.values.allSatisfy { $0 is Double }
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
        } else if let reference = value as? CKRecord.Reference {
            // Save relationship to be applied after all records have been downloaded and persisted
            // to ensure target of the relationship has already been created
            guard let expectedEntityType = property.objectClassName else {
                throw malformed("a Realm relationship type")
            }
            guard let objectIdentifier = objectIdentifier(
                from: reference,
                expectedEntityType: expectedEntityType,
                expectedZoneID: zoneID
            ) else { throw malformed("a CloudKit reference") }
            appendPendingRelationship(
                name: key,
                syncedEntityID: syncedEntityIdentifier,
                targetIdentifiers: [objectIdentifier],
                record: record,
                to: &pendingRelationships
            )
        } else if property.type == .object {
            // Save relationship to be applied after all records have been downloaded and persisted
            // to ensure target of the relationship has already been created
            guard let expectedEntityType = property.objectClassName else {
                throw malformed("a Realm relationship type")
            }
            let targetIdentifiers: [String]
            if let recordName = value as? String,
               let objectIdentifier = objectIdentifier(
                    fromCloudKitRecordName: recordName,
                    expectedEntityType: expectedEntityType
               ) {
                targetIdentifiers = [objectIdentifier]
            } else if value == nil, property.isOptional {
                targetIdentifiers = []
            } else {
                throw malformed("a CloudKit reference or record name")
            }
            appendPendingRelationship(
                name: key,
                syncedEntityID: syncedEntityIdentifier,
                targetIdentifiers: targetIdentifiers,
                record: record,
                to: &pendingRelationships
            )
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
                    isExpectedScalar = value is Bool
                case .float:
                    isExpectedScalar = value is Float
                case .double:
                    isExpectedScalar = value is Double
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

    private static func clearCollection(property: Property, on object: Object) {
        let key = property.name
        if property.isSet {
            switch property.type {
            case .int:
                object.setValue(Set<Int>(), forKey: key)
            case .string:
                object.setValue(Set<String>(), forKey: key)
            case .bool:
                object.setValue(Set<Bool>(), forKey: key)
            case .float:
                object.setValue(Set<Float>(), forKey: key)
            case .double:
                object.setValue(Set<Double>(), forKey: key)
            case .data:
                object.setValue(Set<Data>(), forKey: key)
            case .date:
                object.setValue(Set<Date>(), forKey: key)
            case .UUID:
                object.setValue(Set<UUID>(), forKey: key)
            default:
                object.setValue([], forKey: key)
            }
        } else if property.isArray {
            switch property.type {
            case .int:
                object.setValue(List<Int>(), forKey: key)
            case .string:
                if object[key] is List<URL> {
                    object.setValue(List<URL>(), forKey: key)
                } else {
                    object.setValue(List<String>(), forKey: key)
                }
            case .bool:
                object.setValue(List<Bool>(), forKey: key)
            case .float:
                object.setValue(List<Float>(), forKey: key)
            case .double:
                object.setValue(List<Double>(), forKey: key)
            case .data:
                object.setValue(List<Data>(), forKey: key)
            case .date:
                object.setValue(List<Date>(), forKey: key)
            case .UUID:
                object.setValue(List<UUID>(), forKey: key)
            default:
                object.setValue([], forKey: key)
            }
        } else if property.isMap {
            object.setValue([String: Any](), forKey: key)
        }
    }

    private static func appendPendingRelationship(
        name: String,
        syncedEntityID: String,
        targetIdentifiers: [String],
        record: CKRecord,
        to pendingRelationships: inout [PendingRelationshipRequest]
    ) {
        pendingRelationships.append(
            PendingRelationshipRequest(
                name: name,
                syncedEntityID: syncedEntityID,
                targetIdentifiers: targetIdentifiers,
                sourceRecordChangeTag: record.recordChangeTag,
                expectedModifiedAt: record["modifiedAt"] as? Date,
                expectedExplicitlyModifiedAt:
                    record["explicitlyModifiedAt"] as? Date
            )
        )
    }

    @BigSyncBackgroundActor
    func persistPendingRelationships(
        _ requests: [PendingRelationshipRequest]
    ) async throws {
        for chunk in requests.chunks(ofCount: 5000) {
            try Task.checkCancellation()
            guard !cancelSync else { throw CancellationError() }

            guard let persistenceRealm = realmProvider?.persistenceRealm else { break }

            do {
                //                await persistenceRealm.asyncRefresh()
                try await persistenceRealm.asyncWritePreservingOwnership {
                    try persistPendingRelationships(
                        Array(chunk),
                        in: persistenceRealm
                    )
                }
            } catch {
                logger.error("Error during persistPendingRelationships: \(error)")
                throw error
            }
        }
    }

    @BigSyncBackgroundActor
    private func persistPendingRelationships(
        _ requests: [PendingRelationshipRequest],
        in persistenceRealm: Realm
    ) throws {
        for request in requests {
            try Task.checkCancellation()
            guard !cancelSync else { throw CancellationError() }
            let existingRelationships = persistenceRealm.objects(
                PendingRelationship.self
            ).filter(
                "relationshipName == %@ AND forSyncedEntity.identifier == %@",
                request.name,
                request.syncedEntityID
            )
            persistenceRealm.delete(existingRelationships)

            guard let syncedEntity = persistenceRealm.object(
                ofType: SyncedEntity.self,
                forPrimaryKey: request.syncedEntityID
            ) else { continue }
            for (position, targetIdentifier) in
                request.targetIdentifiers.enumerated() {
                let pendingRelationship = PendingRelationship()
                pendingRelationship.relationshipName = request.name
                pendingRelationship.forSyncedEntity = syncedEntity
                pendingRelationship.targetIdentifier = targetIdentifier
                pendingRelationship.position = position
                pendingRelationship.sourceRecordChangeTag =
                    request.sourceRecordChangeTag
                pendingRelationship.expectedModifiedAt =
                    request.expectedModifiedAt
                pendingRelationship.expectedExplicitlyModifiedAt =
                    request.expectedExplicitlyModifiedAt
                persistenceRealm.add(pendingRelationship)
            }
            if request.targetIdentifiers.isEmpty {
                let pendingRelationship = PendingRelationship()
                pendingRelationship.relationshipName = request.name
                pendingRelationship.forSyncedEntity = syncedEntity
                pendingRelationship.targetIdentifier = nil
                pendingRelationship.sourceRecordChangeTag =
                    request.sourceRecordChangeTag
                pendingRelationship.expectedModifiedAt =
                    request.expectedModifiedAt
                pendingRelationship.expectedExplicitlyModifiedAt =
                    request.expectedExplicitlyModifiedAt
                persistenceRealm.add(pendingRelationship)
            }
        }
    }

    @BigSyncBackgroundActor
    private func applyPendingRelationships(realmProvider: RealmProvider) async throws -> Bool {
        let preparationCancellationGeneration = cancellationGeneration
        let preparationProvider = self.realmProvider
        let preparationContext = recordRebaseContext
        let preparationAccount = activeAccountScopeIdentifier
        let preparationIssuer = acknowledgementIssuerID
        let preparationContainer = activeContainerIdentifier
        let preparationDatabaseScope = activeDatabaseScopeRawValue
        let preparationBinding = activeReplicaBindingGenerationIdentifier
        func validatePreparationOwner() throws {
            try Task.checkCancellation()
            guard !cancelSync,
                  cancellationGeneration == preparationCancellationGeneration,
                  self.realmProvider === preparationProvider,
                  recordRebaseContext == preparationContext,
                  activeAccountScopeIdentifier == preparationAccount,
                  acknowledgementIssuerID == preparationIssuer,
                  activeContainerIdentifier == preparationContainer,
                  activeDatabaseScopeRawValue == preparationDatabaseScope,
                  activeReplicaBindingGenerationIdentifier == preparationBinding else {
                throw CancellationError()
            }
        }
        try validatePreparationOwner()
        guard self.realmProvider === realmProvider else { throw CancellationError() }
        guard let persistenceRealm = realmProvider.persistenceRealm else { return false }

        struct RelationshipGroupKey: Hashable, Sendable {
            let syncedEntityID: String
            let relationshipName: String
        }

        struct RelationshipElement: Equatable, Sendable {
            let position: Int
            let targetIdentifier: String?
            let sourceRecordChangeTag: String?
            let expectedModifiedAt: Date?
            let expectedExplicitlyModifiedAt: Date?
        }

        struct RelationshipGroup: Sendable {
            let key: RelationshipGroupKey
            let entityType: String
            let elements: [RelationshipElement]

            var targetIdentifiers: [String] {
                elements.compactMap(\.targetIdentifier)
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
            let current = Array(
                trackingRealm.objects(PendingRelationship.self).filter(
                    "relationshipName == %@ AND forSyncedEntity.identifier == %@",
                    group.key.relationshipName,
                    group.key.syncedEntityID
                )
            ).sorted { lhs, rhs in
                lhs.position < rhs.position
            }
            let currentElements = current.map {
                RelationshipElement(
                    position: $0.position,
                    targetIdentifier: $0.targetIdentifier,
                    sourceRecordChangeTag: $0.sourceRecordChangeTag,
                    expectedModifiedAt: $0.expectedModifiedAt,
                    expectedExplicitlyModifiedAt:
                        $0.expectedExplicitlyModifiedAt
                )
            }
            return currentElements == group.elements ? current : nil
        }

        // Only committed deferred intents may reach a target transaction.
        // A different owner can leave the shared tracking handle in a write
        // while this actor resumes; its provisional rows are not import work.
        // Keep this snapshot lexical so no frozen Realm survives a suspension.
        let groups: [RelationshipGroup] = {
            let snapshot = committedRealmReadSnapshot(in: persistenceRealm)
            let groupedRelationships = Dictionary(
                grouping: Array(snapshot.objects(PendingRelationship.self))
            ) { relationship in
                RelationshipGroupKey(
                    syncedEntityID: relationship.forSyncedEntity?.identifier ?? "",
                    relationshipName: relationship.relationshipName ?? ""
                )
            }
            return groupedRelationships.compactMap {
                key, relationships -> RelationshipGroup? in
                guard !key.syncedEntityID.isEmpty,
                      !key.relationshipName.isEmpty,
                      let entityType = relationships.first?.forSyncedEntity?
                        .entityType else {
                    return nil
                }
                return RelationshipGroup(
                    key: key,
                    entityType: entityType,
                    elements: relationships.map {
                        RelationshipElement(
                            position: $0.position,
                            targetIdentifier: $0.targetIdentifier,
                            sourceRecordChangeTag: $0.sourceRecordChangeTag,
                            expectedModifiedAt: $0.expectedModifiedAt,
                            expectedExplicitlyModifiedAt:
                                $0.expectedExplicitlyModifiedAt
                        )
                    }.sorted { lhs, rhs in
                        lhs.position < rhs.position
                    }
                )
            }
        }()

        try validatePreparationOwner()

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
        for group in groups {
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
                case stale
                case superseded
                case missingObject
                case unsupportedCollectionBridge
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
                let hasPendingMutation = targetRealm.schema.objectSchema
                    .contains {
                        $0.className == BigSyncPendingMutation.className()
                    }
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
                let currentRecordChangeTag = getRecord(for: syncedEntity)?
                    .recordChangeTag
                let remoteVersionChanged = group.expectedRecordChangeTag != nil
                    && currentRecordChangeTag
                        != group.expectedRecordChangeTag
                guard !hasPendingMutation,
                      syncedEntity.pendingGeneration == nil,
                      !remoteVersionChanged,
                      !(group.expectedRecordChangeTag != nil
                        && localMetadataChanged) else {
                    applicationOutcome = .stale
                    return
                }
                var targetObjects = [Object]()
                targetObjects.reserveCapacity(group.targetIdentifiers.count)
                for targetIdentifier in group.targetIdentifiers {
                    guard let parsedIdentifier = getObjectIdentifier(
                        stringObjectId: targetIdentifier,
                        entityType: className
                    ), let targetObject = targetRealm.object(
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
                        applicationOutcome = .unsupportedCollectionBridge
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
                        applicationOutcome = .unsupportedCollectionBridge
                        return
                    }
                    set.removeAllObjects()
                    for targetObject in targetObjects {
                        set.add(targetObject)
                    }
                } else {
                    originObject.setValue(
                        targetObjects.first,
                        forKey: group.key.relationshipName
                    )
                }
                // Realm KVO can synchronously reenter the adapter during
                // assignment. Reject a retired owner before this write commits.
                try validatePreparationOwner()
            }

#if DEBUG
            try await _testAfterPendingRelationshipTargetWrite?()
#endif
            try validatePreparationOwner()
            if case .unsupportedCollectionBridge = applicationOutcome {
                logger.error(
                    "QSCloudKitSynchronizer >> Retaining deferred relationship \(group.key.relationshipName) for \(group.key.syncedEntityID) because its Realm collection bridge was unavailable"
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
    private func hasValidServerRecordProof(_ entity: SyncedEntity) -> Bool {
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
    private func hadPriorServerMembership(_ entity: SyncedEntity) -> Bool {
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
            let targetRealmIdentity = BigSyncMutationTrackingRegistry.identity(
                for: targetRealm.configuration
            )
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
    private func isCompletedChangeFeedReset(
        _ state: RebuildProvenanceState
    ) -> Bool {
        !state.isActive && state.phase == "complete"
    }

    private func changeFeedResetMode(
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
    private func prioritizedEntityTypeWithPendingUploadOrDeletion() -> String? {
        guard let persistenceRealm = realmProvider?.persistenceRealm,
              !priorityEntityTypeNames.isEmpty else { return nil }
        let pendingStates = [
            SyncedEntityState.new.rawValue,
            SyncedEntityState.changed.rawValue,
            SyncedEntityState.deletedLocally.rawValue,
        ]
        let trackingSnapshot = committedRealmReadSnapshot(in: persistenceRealm)
        let quarantinedNames = identityQuarantinedRecordNames(in: trackingSnapshot)
        let pendingEntities = transportEligiblePendingEntities(trackingSnapshot.objects(SyncedEntity.self))
        for entityType in priorityEntityTypeNames {
            guard isOwnedEntityType(entityType) else { continue }
            let targetSnapshot = realmProvider?.targetReaderRealmPerSchemaName[entityType]
                .map { committedRealmReadSnapshot(in: $0) }
            if pendingEntities.where({
                $0.state.in(pendingStates) && $0.entityType == entityType
            }).contains(where: { entity in
                !quarantinedNames.contains(entity.identifier)
                    && !recordIsBlocked(entity.identifier, entityType: entity.entityType,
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
        restrictedToEntityType restrictedEntityType: String? = nil
    ) async throws -> [PreparedRecordUpload] {
#if DEBUG
        // Read the RealmBackgroundActor-owned debug set before creating or
        // enumerating any live Realm query. Record materialization below is
        // deliberately non-suspending.
        let dummyRecordIdentifiers = await dummyRecordIdentifiers
#endif
        guard let persistenceRealm = realmProvider?.persistenceRealm else { return [] }
        // A reentrant owner may hold a provisional write on the shared
        // tracking handle. Selection and generation capture share one durable cut.
        let trackingSnapshot = committedRealmReadSnapshot(in: persistenceRealm)
        let quarantinedNames = identityQuarantinedRecordNames(in: trackingSnapshot)
        let allResults = transportEligiblePendingEntities(
            trackingSnapshot.objects(SyncedEntity.self)
        )
        let results: Results<SyncedEntity>
        if let restrictedEntityType {
            results = allResults.where {
                $0.state == state.rawValue && $0.entityType == restrictedEntityType
            }
        } else {
            results = allResults.where { $0.state == state.rawValue }
        }
        // Realm Results.compactMap is lazy. Finish native enumeration before
        // the first await, even for frozen results. An Objective-C fast
        // enumerator cannot outlive its autorelease pool during staging.
        let candidateIdentifiers = results.reduce(into: [String]()) { identifiers, entity in
            let name = entity.identifier
            if !quarantinedNames.contains(name) { identifiers.append(name) }
        }
        var resultArray = [PreparedRecordUpload]()
        var includedEntityIDs = Set<String>()

        func appendUploadRecords(
            matching include: (String) -> Bool
        ) async throws {
            for identifier in candidateIdentifiers {
                guard include(identifier) else { continue }
                if resultArray.count >= limit {
                    return
                }
                guard let candidate = trackingSnapshot.object(
                    ofType: SyncedEntity.self,
                    forPrimaryKey: identifier
                ) else {
                    continue
                }
                try await appendUploadRecords(startingAt: candidate)
            }
        }

        func appendUploadRecords(startingAt syncedEntity: SyncedEntity) async throws {
            if let restrictedEntityType, syncedEntity.entityType != restrictedEntityType {
                return
            }
            if resultArray.count >= limit {
                return
            }

            if !isOwnedEntityType(syncedEntity.entityType) {
                return
            }

            let targetSnapshot: Realm?
            if let target = realmProvider?.targetReaderRealmPerSchemaName[syncedEntity.entityType] {
                targetSnapshot = committedRealmReadSnapshot(in: target)
            } else {
                targetSnapshot = nil
            }
            guard syncedEntityIsEligibleForActiveAccount(
                syncedEntity, targetReadSnapshot: targetSnapshot
            ) else { return }

            guard trackingMutationIsEligibleForActiveTransport(
                syncedEntity
            ) else { return }

            guard syncedEntity.state == state.rawValue,
                  !includedEntityIDs.contains(syncedEntity.identifier) else {
                return
            }
            let entityIdentifier = syncedEntity.identifier
            guard !recordIsBlocked(entityIdentifier, entityType: syncedEntity.entityType,
                targetReadSnapshot: targetSnapshot) else { return }
            let generation = syncedEntity.pendingGeneration
            if let generation,
               !preparedGenerationIsEligibleForActiveTransport(
                    recordName: entityIdentifier,
                    entityType: syncedEntity.entityType,
                    generation: generation,
                    trackingReadSnapshot: trackingSnapshot,
                    targetReadSnapshot: targetSnapshot
               ) {
                return
            }
#if DEBUG
            let isDummyRecord = dummyRecordIdentifiers.contains(entityIdentifier)
#else
            let isDummyRecord = false
#endif
            guard let record = try recordToUpload(
                syncedEntity: syncedEntity,
                isDummyRecord: isDummyRecord,
                targetReadSnapshot: targetSnapshot
            ) else {
                try await markCommittedMissingUploadTargetDeleted(syncedEntity)
                return
            }
            resultArray.append(
                try await prepareContractUpload(record: record, generation: generation,
                    comparisonBase: preparedComparisonBase(for: record, entityType: syncedEntity.entityType,
                        targetReadSnapshot: targetSnapshot))
            )
            includedEntityIDs.insert(entityIdentifier)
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

        return resultArray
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
        targetReadSnapshot: Realm? = nil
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
            let template: CKRecord
            if targetZoneID == nil,
               let base = object.realm?.object(ofType: BigSyncRecordBaseline.self,
                    forPrimaryKey: syncedEntity.identifier),
               base.namespace == recordRebaseContext?.namespace, !base.isComparisonInvalidated,
               let systemFields = base.acceptedSystemFields {
                template = try BigSyncRecordPayload.record(systemFields: systemFields)
                guard template.recordID == record.recordID,
                      template.recordType == record.recordType,
                      template.recordChangeTag == base.serverChangeTag else {
                    throw BigSyncRecordRebaseError.inconsistentReceipt(syncedEntity.identifier)
                }
            } else if targetZoneID == nil,
                      let base = object.realm?.object(ofType: BigSyncRecordBaseline.self,
                          forPrimaryKey: syncedEntity.identifier),
                      base.isComparisonInvalidated {
                // Target disposition committed before the tracking cache may
                // have been reset. An old encodedRecord is not recreation CAS
                // authority, including after restart.
                template = CKRecord(recordType: record.recordType, recordID: record.recordID)
            } else {
                template = record
            }
            return try BigSyncRecordPayload.record(from: object, recordID: record.recordID,
                template: template, assetManager: forceDataTypeInsteadOfAsset ? nil : persistentAssetManager)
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

                if property.type == PropertyType.object,
                   !property.isArray, !property.isSet, !property.isMap {
                    if let value = object[property.name] {
                        guard let target = value as? Object,
                              let targetPrimaryKey = type(of: target).primaryKey()
                                ?? target.objectSchema.primaryKeyProperty?.name,
                              let targetEntityType = property.objectClassName else {
                            throw unsupportedProperty()
                        }
                        let targetIdentifier = Self.getTargetObjectStringIdentifier(for: target, usingPrimaryKey: targetPrimaryKey)
                        let referenceIdentifier = "\(targetEntityType).\(targetIdentifier)"
                        try Self.validateCloudKitRecordName(referenceIdentifier)
                        let recordID = CKRecord.ID(recordName: referenceIdentifier, zoneID: zoneID)
                        record[property.name] = recordID.recordName as CKRecordValue
                    } else {
                        record[property.name] = nil
                    }
                } else if property.isSet {
                    let value = object[property.name]
                    switch property.type {
                    case .object:
                        /// We may get MutableSet<Cat> here
                        /// The item cannot be casted as MutableSet<Object>
                        /// It can be casted at a low-level type `SetBase`
                        /// Updated -- see: https://github.com/caiyue1993/IceCream/pull/256#issuecomment-1034336992
                        guard let set = value as? RLMSwiftCollectionBase else { throw unsupportedProperty() }
                        var referenceArray = [String]()
                        let wrappedSet = set._rlmCollection
                        for index in 0..<wrappedSet.count {
                            guard let object = wrappedSet[index] as? Object,
                                  let targetPrimaryKey = (type(of: object).primaryKey() ?? object.objectSchema.primaryKeyProperty?.name) else {
                                throw unsupportedProperty()
                            }
                            if (object as? SoftDeletable)?.isDeleted == true { continue }
                            let targetIdentifier = Self.getTargetObjectStringIdentifier(for: object, usingPrimaryKey: targetPrimaryKey)
                            let referenceIdentifier = "\(property.objectClassName!).\(targetIdentifier)"
                            try Self.validateCloudKitRecordName(referenceIdentifier)
                            let recordID = CKRecord.ID(recordName: referenceIdentifier, zoneID: zoneID)
                            referenceArray.append(recordID.recordName)
                        }
                        record[property.name] = referenceArray.isEmpty
                            ? nil
                            : referenceArray as CKRecordValue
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
                    case .object:
                        /// We may get List<Cat> here
                        /// The item cannot be casted as List<Object>
                        /// It can be casted at a low-level type `ListBase`
                        /// Updated -- see: https://github.com/caiyue1993/IceCream/pull/256#issuecomment-1034336992
                        guard let list = value as? RLMSwiftCollectionBase else { throw unsupportedProperty() }
                        var referenceArray = [String]()
                        let wrappedArray = list._rlmCollection
                        for index in 0..<wrappedArray.count {
                            guard let object = wrappedArray[index] as? Object,
                                  let targetPrimaryKey = (type(of: object).primaryKey() ?? object.objectSchema.primaryKeyProperty?.name) else {
                                throw unsupportedProperty()
                            }
                            if (object as? SoftDeletable)?.isDeleted == true { continue }
                            let targetIdentifier = Self.getTargetObjectStringIdentifier(for: object, usingPrimaryKey: targetPrimaryKey)
                            let referenceIdentifier = "\(property.objectClassName!).\(targetIdentifier)"
                            try Self.validateCloudKitRecordName(referenceIdentifier)
                            let recordID = CKRecord.ID(recordName: referenceIdentifier, zoneID: zoneID)
                            referenceArray.append(recordID.recordName)
                        }
                        record[property.name] = referenceArray.isEmpty
                            ? nil
                            : referenceArray as CKRecordValue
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

        let remotelyDeleted: [RemoteDeletionSnapshot] = {
            let trackingSnapshot = committedRealmReadSnapshot(in: persistenceRealm)
            return trackingSnapshot.objects(SyncedEntity.self)
                .where { $0.state == SyncedEntityState.deletedRemotely.rawValue }
                .compactMap { entity -> RemoteDeletionSnapshot? in
                    guard !self.excludedClassNames.contains(entity.entityType) else { return nil }
                    let prefix = entity.entityType + "."
                    guard entity.identifier.hasPrefix(prefix) else { return nil }
                    return RemoteDeletionSnapshot(
                        recordName: entity.identifier,
                        entityType: entity.entityType,
                        objectIdentifier: String(entity.identifier.dropFirst(prefix.count))
                    )
                }
        }()
        try validateOwner()

        let deletionsByRealm = Dictionary(grouping: remotelyDeleted) { deletion in
            realmProvider.targetReaderRealmPerSchemaName[deletion.entityType]
                .map { BigSyncMutationTrackingRegistry.identity(for: $0.configuration) }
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
                    if targetRealm.schema.objectSchema.contains(where: {
                        $0.className == BigSyncPendingMutation.className()
                    }), targetRealm.object(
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
                    targetRealm.delete(object)
                    committedRecordNames.insert(deletion.recordName)
                }
                try validateOwner()
            }
        }

#if DEBUG
        try await _testBeforeCleanupTrackingWrite?()
#endif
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

            let retiredIdentifiers = Set(entitiesToDelete.map(\.identifier))
            let obsoleteRelationships = Array(
                persistenceRealm.objects(PendingRelationship.self)
            ).filter { relationship in
                guard let ownerIdentifier = relationship.forSyncedEntity?
                    .identifier else {
                    return true
                }
                return retiredIdentifiers.contains(ownerIdentifier)
            }
            persistenceRealm.delete(obsoleteRelationships)
            persistenceRealm.delete(entitiesToDelete)
            try validateOwner()
        }
        try validateOwner()
    }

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
                    BigSyncMutationTrackingRegistry.identity(
                        for: realm.configuration
                    )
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

    private nonisolated func semanticReplacementDisposition(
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
                    BigSyncMutationTrackingRegistry.identity(
                        for: realm.configuration
                    )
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

                let fetchedModifiedAts = chunk.compactMap { item -> (String, Date)? in
                    guard let modifiedAt = item.record["modifiedAt"] as? Date else {
                        return nil
                    }
                    return (item.syncedEntityID, modifiedAt)
                }
                for (syncedEntityID, modifiedAt) in fetchedModifiedAts {
                    recentlyFetchedRecordModifiedAts[syncedEntityID] = modifiedAt
                }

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
                                preservedDispositionsByRecordName:
                                    [String: InboundLiveDisposition],
                                retiredPendingGenerations: [String: String],
                                identityQuarantines: [BigSyncInboundSemanticQuarantine]
                            ) in
                            try validateOwner()
                            var relationshipRequests =
                                [PendingRelationshipRequest]()
                            var appliedRecordNames = Set<String>()
                            var preservedDispositionsByRecordName =
                                [String: InboundLiveDisposition]()
                            var retiredPendingGenerations = [String: String]()
                            var identityQuarantines = [BigSyncInboundSemanticQuarantine]()
                            guard realmProvider.targetReaderRealms != nil else {
                                return ([], [], [:], [:], [])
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
                                        BigSyncMutationTrackingRegistry.identity(
                                            for: targetReaderRealm.configuration
                                        )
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
                                            case .committed:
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
                                            relationshipRequests.append(
                                                contentsOf: try self.applyChanges(
                                                    in: candidate.record,
                                                    to: object,
                                                    syncedEntityID: candidate.syncedEntityID,
                                                    syncedEntityState: candidate.syncedEntityState,
                                                    entityType: candidate.entityType,
                                                    isNewlyCreatedReceiver: isNewlyCreatedReceiver,
                                                    acceptsServerSnapshot: acceptsServerSnapshot
                                                        || replacementDisposition == .preferIncomingRecord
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
                                            appliedRecordNames.insert(
                                                candidate.syncedEntityID
                                            )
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
                                preservedDispositionsByRecordName,
                                retiredPendingGenerations,
                                identityQuarantines
                            )
                    }()
                    try validateOwner()
                    let relationshipRequests = importResult.relationships
                    let appliedRecordNames = importResult.appliedRecordNames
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
                    // Journal-enabled Realms never use the pre-journal
                    // timestamp scanner during normal operation. Once persistence
                    // publication succeeds, its temporary inbound suppression
                    // entry can be released immediately. Failed publication
                    // deliberately retains the marker until redelivery.
                    for item in chunk {
                        let targetRealm = realmProvider.targetReaderRealmPerSchemaName[item.entityType]
                        if quarantinedNames.contains(item.syncedEntityID)
                            || targetRealm?.schema.objectSchema.contains(where: {
                                $0.className == BigSyncPendingMutation.className()
                            }) == true {
                            recentlyFetchedRecordModifiedAts.removeValue(forKey: item.syncedEntityID)
                        }
                    }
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
            let key = BigSyncMutationTrackingRegistry.identity(for: realm.configuration)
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
                dispositionsByRecordName[recordID.recordName] = try await reconcilePhysicalDeletion(
                    recordID: recordID, type: objectClass, in: targetRealm)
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
                        if let object = object as? SoftDeletable {
                            object.isDeleted = true
                        }
                    }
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

    @BigSyncBackgroundActor
    public func preparedRecordsToUpload(
        limit: Int,
        restrictedToEntityType: String?
    ) async throws -> [PreparedRecordUpload] {
        let preparationCancellationGeneration = cancellationGeneration
        let preparationProvider = realmProvider
        let preparationContext = recordRebaseContext
        let preparationAccount = activeAccountScopeIdentifier
        let preparationIssuer = acknowledgementIssuerID
        let preparationContainer = activeContainerIdentifier
        let preparationDatabaseScope = activeDatabaseScopeRawValue
        let preparationBinding = activeReplicaBindingGenerationIdentifier
        func validatePreparationOwner() throws {
            try Task.checkCancellation()
            guard !cancelSync,
                  cancellationGeneration == preparationCancellationGeneration,
                  realmProvider === preparationProvider,
                  recordRebaseContext == preparationContext,
                  activeAccountScopeIdentifier == preparationAccount,
                  acknowledgementIssuerID == preparationIssuer,
                  activeContainerIdentifier == preparationContainer,
                  activeDatabaseScopeRawValue == preparationDatabaseScope,
                  activeReplicaBindingGenerationIdentifier == preparationBinding else {
                throw CancellationError()
            }
        }
        try validatePreparationOwner()
        if !hasChanges {
            if let persistenceRealm = realmProvider?.persistenceRealm {
                updateHasChanges(realm: committedRealmReadSnapshot(in: persistenceRealm))
            }
            try validatePreparationOwner()
            if !hasChanges {
                return []
            }
        }

        var recordsArray = [PreparedRecordUpload]()
        let recordLimit = limit == 0 ? Int.max : limit
        var uploadingState = SyncedEntityState.new
        let targetEntityType = restrictedToEntityType ?? prioritizedEntityTypeWithPendingUploadOrDeletion()

        var innerLimit = recordLimit
        while recordsArray.count < recordLimit && uploadingState.rawValue < SyncedEntityState.deletedLocally.rawValue {
            try validatePreparationOwner()

            try await recordsArray.append(
                contentsOf: self.recordsToUpload(
                    withState: uploadingState,
                    limit: innerLimit,
                    restrictedToEntityType: targetEntityType
                )
            )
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
        guard let tracking = realmProvider?.persistenceRealm else { return [] }
        let trackingSnapshot = committedRealmReadSnapshot(in: tracking)
        let quarantinedNames = identityQuarantinedRecordNames(in: trackingSnapshot)
        var targetSnapshots = [String: Realm]()
        let eligibleRecords = recordsArray.filter { item in
            guard !quarantinedNames.contains(item.record.recordID.recordName) else { return false }
            // A staged comparison proof may be needed to reconcile an
            // uncertain server result even if the local journal advanced.
            if item.comparisonBase?.submissionIdentity != nil {
                return stagedNoteIsCurrent(item, snapshots: &targetSnapshots)
            }
            return preparedMutationIsCurrentForPreparation(
                recordName: item.record.recordID.recordName, entityType: item.record.recordType,
                generation: item.generation, trackingReadSnapshot: trackingSnapshot,
                targetReadSnapshots: &targetSnapshots)
        }
        try validatePreparationOwner()
        return try attachingRetainedDeletionQuarantineEvidence(to: eligibleRecords)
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
    private func acknowledgeUploadReceipts(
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
                    let realmIdentity = BigSyncMutationTrackingRegistry.identity(
                        for: targetReaderRealm.configuration
                    )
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
                            if let receipt = comparisonReceipts[recordName] {
                                guard try comparisonReceiptIsCurrent(receipt,
                                    recordName: recordName, in: targetReaderRealm,
                                    readBoundary: .ownedTargetTransaction) else { continue }
                            }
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
        let preparationCancellationGeneration = cancellationGeneration
        let preparationProvider = realmProvider
        let preparationContext = recordRebaseContext
        let preparationAccount = activeAccountScopeIdentifier
        let preparationIssuer = acknowledgementIssuerID
        let preparationContainer = activeContainerIdentifier
        let preparationDatabaseScope = activeDatabaseScopeRawValue
        let preparationBinding = activeReplicaBindingGenerationIdentifier
        func validatePreparationOwner() throws {
            try Task.checkCancellation()
            guard !cancelSync,
                  cancellationGeneration == preparationCancellationGeneration,
                  realmProvider === preparationProvider,
                  recordRebaseContext == preparationContext,
                  activeAccountScopeIdentifier == preparationAccount,
                  acknowledgementIssuerID == preparationIssuer,
                  activeContainerIdentifier == preparationContainer,
                  activeDatabaseScopeRawValue == preparationDatabaseScope,
                  activeReplicaBindingGenerationIdentifier == preparationBinding else {
                throw CancellationError()
            }
        }
        try validatePreparationOwner()
        var deletions = [PreparedRecordDeletion]()
        guard let provider = realmProvider,
              let persistenceRealm = provider.persistenceRealm else { return [] }
        let targetEntityType = restrictedToEntityType ?? prioritizedEntityTypeWithPendingUploadOrDeletion()
        if let targetEntityType, !isOwnedEntityType(targetEntityType) { return [] }

        struct DeletionCandidate {
            let identifier: String
            let entityType: String
            let generation: String
        }
        // Detach the complete durable selection before evidence preparation can
        // suspend. Neither provisional tracking nor target state grants transport
        // admission, and no frozen Realm/managed row crosses an ownership wait.
        let candidates: [DeletionCandidate] = try {
            let trackingSnapshot = committedRealmReadSnapshot(in: persistenceRealm)
            let quarantinedNames = identityQuarantinedRecordNames(in: trackingSnapshot)
            let entities = transportEligiblePendingEntities(trackingSnapshot.objects(SyncedEntity.self))
            return try entities.compactMap { entity in
                guard entity.entityState == .deletedLocally,
                      isOwnedEntityType(entity.entityType),
                      !quarantinedNames.contains(entity.identifier),
                      targetEntityType == nil || entity.entityType == targetEntityType else { return nil }
                let type = realmObjectClass(name: entity.entityType)
                if let type, BigSyncRecordLifecycle.retainsTombstone(type) {
                    throw BigSyncRecordContractError.missingRetainedTarget(entity.identifier)
                }
                let targetSnapshot = provider.targetReaderRealmPerSchemaName[entity.entityType]
                    .map { committedRealmReadSnapshot(in: $0) }
                guard syncedEntityIsEligibleForActiveAccount(entity, targetReadSnapshot: targetSnapshot),
                      let generation = entity.pendingGeneration,
                      preparedGenerationIsEligibleForActiveTransport(
                        recordName: entity.identifier, entityType: entity.entityType, generation: generation,
                        trackingReadSnapshot: trackingSnapshot, targetReadSnapshot: targetSnapshot) else { return nil }
                return DeletionCandidate(identifier: entity.identifier,
                    entityType: entity.entityType, generation: generation)
            }
        }()
        try validatePreparationOwner()
        for candidate in candidates {
            try validatePreparationOwner()
            if deletions.count >= limit { break }
            let recordID = CKRecord.ID(recordName: candidate.identifier, zoneID: zoneID)
            if let type = realmObjectClass(name: candidate.entityType),
               type is BigSyncRecordContractProviding.Type,
               let target = provider.targetReaderRealmPerSchemaName[type.className()] {
                if let evidence = try await preparePhysicalDeletionEvidence(
                    recordID: recordID, type: type, generation: candidate.generation, in: target) {
                    try validatePreparationOwner()
                    deletions.append(.init(recordID: recordID, generation: candidate.generation, evidence: evidence))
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
                let realmIdentity = BigSyncMutationTrackingRegistry.identity(
                    for: targetReaderRealm.configuration
                )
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
        // didFinishImport is reached only after the operation that consumed
        // prepared CKAssets is terminal. Realm data, not these files, owns any
        // still-pending generation, so future retries can safely rematerialize
        // their current values without retaining superseded offline versions.
        progress("adapter-import-assets-started")
        try validateOwner()
        persistentAssetManager.clearAssetFiles()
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

    private struct InboundPageNamespace {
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
    private func activeTransportMatches(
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
    private func requireCurrentTransport(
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

    private static func commitInboundPage(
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

    private static func hasValidCommitProof(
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
    private static func removeUnreferencedPageReceipts(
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
    private func shouldRebaseTrackedDeletion(_ entity: SyncedEntity) throws -> Bool {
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

    private func recordRebasePolicy(for object: Object) throws -> BigSyncRecordRebasePolicy {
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

    private enum RecordApplication {
        case notAdopted
        case committed
        case preservedPendingLocal(generation: String)
        case preservedDeletion
        case unresolved(String)
    }

    @BigSyncBackgroundActor
    private func applyRecordRebase(
        record: CKRecord, objectType: Object.Type, objectIdentifier: any Sendable,
        existingObject: Object?, context: BigSyncRecordRebaseContext, in realm: Realm
    ) throws -> RecordApplication {
        guard BigSyncRecordBaseline.isEnabled(in: realm) else { return .notAdopted }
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
            ? currentNamespaceBase?.fieldDigests : nil
        var base = acceptedBase
        var submittedLiveNoteText: Data?
        if let contract, let submitted = matchingSubmission(recordName: name, context: context, in: realm),
           contract.acceptsBaselineSignature(submitted.schemaSignature),
           submitted.comparisonRevision == currentNamespaceBase?.revision {
            if contract.declaration.deletion == .versionedNote, localDeleted,
               submitted.fields["isDeleted"] != local["isDeleted"] {
                submittedLiveNoteText = submitted.fields["text"]
            }
            if Dictionary(uniqueKeysWithValues: submitted.fields.map { ($0.key, $0.value) }) == remote {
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
                try BigSyncRecordEvidenceStore(context: context, realm: realm).preserveNoteCopy(
                    losingObject: object, record: record, fieldNames: contract.declaration.preserveConflictingFields)
                _ = try applyComparisonFields(Set(remote.keys), record: record, decoded: remoteObject, object: object,
                    isNew: existingObject == nil, objectIdentifier: objectIdentifier,
                    local: local, remote: remote, pending: true, context: context, in: realm)
                if let submission = matchingSubmission(recordName: name, context: context, in: realm) { realm.delete(submission) }
                return .committed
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
                    try evidence.preserveNoteCopy(losingObject: liveObject, record: record, fieldNames: ["text"])
                }
            } else if let contract, let base {
                try preserveConflictingTextIfNeeded(object: object, remoteObject: remoteObject,
                    record: record, base: base, local: local, remote: remote,
                    selected: transition.incomingFields, contract: contract, context: context, in: realm)
            }
            _ = try applyComparisonFields(transition.incomingFields, record: record, decoded: remoteObject, object: object,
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
            return .committed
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
        return true
    }

    @BigSyncBackgroundActor
    private func preparedComparisonBase(for record: CKRecord, entityType: String,
                                        targetReadSnapshot: Realm? = nil) throws -> BigSyncPreparedRecordBase? {
        guard let context = recordRebaseContext,
              let realm = realmProvider?.targetReaderRealmPerSchemaName[entityType],
              BigSyncRecordBaseline.isEnabled(in: realm),
              let type = realmObjectClass(name: entityType),
              try recordRebasePolicy(for: type.init()) != .disabled else { return nil }
        let object = try decodedComparisonObject(record, type: type)
        let snapshot = targetReadSnapshot ?? committedRealmReadSnapshot(in: realm)
        let rawBase = snapshot.object(
            ofType: BigSyncRecordBaseline.self, forPrimaryKey: record.recordID.recordName)
        let base = rawBase.flatMap {
            ($0.namespace == context.namespace || ($0.isComparisonInvalidated && $0.namespace.isEmpty))
                ? $0 : nil
        }
        return .init(context: context,
                     revision: base?.revision,
                     fields: try BigSyncRecordFingerprint.fields(of: object),
                     schemaSignature: try BigSyncCompiledRecordContract.compile(object)?.signature ?? "")
    }

    /// An open transaction flag says nothing about the caller's ownership.
    /// Only the journal-consuming target writer selects the live-write mode;
    /// tracking acknowledgement and quarantine cleanup observe committed data.
    private enum ComparisonReceiptReadBoundary {
        case committed
        case ownedTargetTransaction
    }

    @BigSyncBackgroundActor
    private func comparisonReceiptIsCurrent(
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
            let key = BigSyncMutationTrackingRegistry.identity(for: realm.configuration)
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
                        let rawBase = realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name)
                        let base = rawBase.flatMap {
                            ($0.namespace == proof.context.namespace || ($0.isComparisonInvalidated && $0.namespace.isEmpty))
                                ? $0 : nil
                        }
                        // Resume the exact accepted receipt if the target base
                        // committed before tracking acknowledgement. Tag and
                        // payload must both match; a newer base is not a match.
                        let alreadyInstalled = base?.isComparisonInvalidated == false
                            && base?.fieldDigests == proof.fields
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
                           matchingSubmission(recordName: name, context: proof.context, in: realm)?.candidateIdentity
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
                           submitted.comparisonRevision == proof.revision,
                           submitted.candidateIdentity == proof.submissionIdentity,
                           submitted.fields.reduce(into: [String: Data](), { $0[$1.key] = $1.value }) == proof.fields {
                            realm.delete(submitted)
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

    private struct RetainedDeletionUploadReceipt {
        let recordID: CKRecord.ID
        let recordType: String
        let changeTag: String?
    }

    /// No managed Realm value crosses tracking admission. This observation is
    /// local to an acknowledgement, not persisted as another recovery queue.
    private struct RetainedDeletionQuarantineCleanup {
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
    private func attachingRetainedDeletionQuarantineEvidence(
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
    private func requireRetainedDeletionQuarantinesSettled(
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
    private func retireAcceptedRetainedDeletionQuarantines(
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
        signature: String, context: BigSyncRecordRebaseContext, in realm: Realm
    ) throws -> String {
        try BigSyncRecordEvidenceStore(context: context, realm: realm).preserveConflict(
            record: record, object: object, generation: generation,
            revision: revision, signature: signature,
            incomingFields: BigSyncRecordFingerprint.fields(of: decodedComparisonObject(record, type: type(of: object))))
    }

    private func preserveConflictingTextIfNeeded(
        object: Object, remoteObject: Object, record: CKRecord,
        base: [String: Data], local: [String: Data], remote: [String: Data],
        selected: Set<String>, contract: BigSyncCompiledRecordContract,
        context: BigSyncRecordRebaseContext, in realm: Realm
    ) throws {
        let fields = contract.declaration.preserveConflictingFields.filter {
            local[$0] != base[$0] && remote[$0] != base[$0] && local[$0] != remote[$0]
        }
        guard !fields.isEmpty else { return }
        let store = BigSyncRecordEvidenceStore(context: context, realm: realm)
        let locallyLosing = Set(fields.filter { selected.contains($0) })
        let remotelyLosing = Set(fields).subtracting(locallyLosing)
        if !locallyLosing.isEmpty {
            try store.preserveNoteCopy(losingObject: object, record: record, fieldNames: locallyLosing)
        }
        if !remotelyLosing.isEmpty {
            try store.preserveNoteCopy(losingObject: remoteObject, record: record, fieldNames: remotelyLosing)
        }
    }

    @BigSyncBackgroundActor
    private func recordIsBlocked(_ recordName: String, entityType: String,
                                 targetReadSnapshot: Realm? = nil) -> Bool {
        guard let context = recordRebaseContext,
              let realm = realmProvider?.targetReaderRealmPerSchemaName[entityType] else { return false }
        return BigSyncRecordEvidenceStore(context: context,
            realm: targetReadSnapshot ?? realm).isBlocked(recordName: recordName)
    }

    private func conflictLifetimes(local: CKRecord, incoming: CKRecord,
        policy: BigSyncRecordRebasePolicy?) -> (local: String?, incoming: String?) {
        guard case let .lifetimeBundle(field, _) = policy else { return (nil, nil) }
        return (local[field] as? String, incoming[field] as? String)
    }

    private func requiredLifecycleChoice(lifetimes: (local: String?, incoming: String?)) throws
        -> BigSyncRecordConflictChoice? {
        guard lifetimes.local != lifetimes.incoming,
              let incoming = try BigSyncLifetimeID.prefersIncoming(local: lifetimes.local,
                  incoming: lifetimes.incoming) else { return nil }
        return incoming ? .useIncoming : .keepLocal
    }

    @BigSyncBackgroundActor
    public func unresolvedRecordConflicts() throws -> [BigSyncRecordConflictSnapshot] {
        guard let context = recordRebaseContext else { return [] }
        var result = [BigSyncRecordConflictSnapshot]()
        var seen = Set<String>()
        for realm in realmProvider?.targetReaderRealms ?? [] {
            guard realm.schema.objectSchema.contains(where: { $0.className == BigSyncRecordConflict.className() }) else {
                continue
            }
            let snapshot = committedRealmReadSnapshot(in: realm)
            for row in snapshot.objects(BigSyncRecordConflict.self).where({
                $0.namespace == context.namespace && !$0.isResolved
            }) where seen.insert(row.id).inserted {
                let local = try BigSyncRecordPayload.decode(row.localPayload)
                let incoming = try BigSyncRecordPayload.decode(row.incomingPayload)
                let type = realmObjectClass(name: row.entityType)
                let policy = type.flatMap { $0 as? BigSyncRecordContractProviding.Type }?.bigSyncRecordContract.policy
                let lifetimes = conflictLifetimes(local: local, incoming: incoming, policy: policy)
                result.append(.init(id: row.id, recordName: row.recordName, entityType: row.entityType,
                    reason: row.reason, generation: row.generation, createdAt: row.createdAt,
                    localText: local["text"] as? String, incomingText: incoming["text"] as? String,
                    localTitle: local["title"] as? String, incomingTitle: incoming["title"] as? String,
                    localLifetime: lifetimes.local, incomingLifetime: lifetimes.incoming,
                    localIsDeleted: BigSyncCloudKitBooleanCodec.decode(local["isDeleted"]) == true,
                    incomingIsDeleted: BigSyncCloudKitBooleanCodec.decode(incoming["isDeleted"]) == true,
                    requiredChoice: try requiredLifecycleChoice(lifetimes: lifetimes)))
            }
        }
        return result.sorted { $0.id < $1.id }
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
            guard realm.schema.objectSchema.contains(where: { $0.className == BigSyncRecordConflict.className() }) else {
                continue
            }
            if realm.refresh() {
                invalidateEvidenceInspectionCache(for: realm)
            }
            try validateOwner()
            guard let selected = realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: id),
                  selected.namespace == context.namespace, !selected.isResolved else { continue }
            let name = selected.recordName, typeName = selected.entityType
            let incoming = try BigSyncRecordPayload.decode(selected.incomingPayload,
                                                           assetManager: persistentAssetManager)
#if DEBUG
            try await _testBeforeRecordConflictDecisionWrite?()
#endif
            try await writeTargetRealmPreservingEvidenceCache(realm) {
                try validateConflictAuthority()
                try context.validate(in: realm)
                guard recordRebaseContext == context,
                      let conflict = realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: id),
                      !conflict.isResolved, conflict.namespace == context.namespace,
                      conflict.generation == expectedGeneration,
                      let pending = realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name),
                      pending.generation == expectedGeneration, pendingMutationIsEligibleForActiveTransport(pending),
                      let type = realmObjectClass(name: typeName),
                      let objectID = getObjectIdentifier(recordName: name, entityType: typeName),
                      let object = realm.object(ofType: type, forPrimaryKey: objectID),
                      let contract = try BigSyncCompiledRecordContract.compile(object),
                      incoming.recordID.zoneID == recordZoneID,
                      incoming.recordID.recordName == name, incoming.recordType == typeName,
                      (realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name)
                        .flatMap { ($0.namespace == context.namespace || ($0.isComparisonInvalidated && $0.namespace.isEmpty)) ? $0.revision : nil })
                        == conflict.comparisonRevision else {
                    throw BigSyncRecordContractError.staleConflict
                }
                try (type as? BigSyncInboundSemanticRecordValidating.Type)?.validateInboundSemanticRecord(incoming)
                try (type as? BigSyncInboundSemanticReplacementValidating.Type)?
                    .validateInboundSemanticReplacement(incoming, existingObject: object)
                let currentRecord = try BigSyncRecordPayload.record(from: object, recordID: incoming.recordID)
                let lifetimes = conflictLifetimes(local: currentRecord, incoming: incoming,
                    policy: contract.declaration.policy)
                if let required = try requiredLifecycleChoice(lifetimes: lifetimes), required != choice {
                    throw BigSyncRecordContractError.staleConflict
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
    /// A newer live edit can still require reconciliation with an earlier
    /// uncertain save. A deletion revokes permission to transmit live text.
    @BigSyncBackgroundActor
    private func stagedNoteIsCurrent(_ item: PreparedRecordUpload, snapshots: inout [String: Realm]) -> Bool {
        let entity = item.record.recordType
        guard let type = realmObjectClass(name: entity),
              BigSyncRecordLifecycle.usesVersionedNoteDeletion(type) else { return true }
        let name = item.record.recordID.recordName
        guard let context = recordRebaseContext, context == item.comparisonBase?.context,
              let target = realmProvider?.targetReaderRealmPerSchemaName[entity],
              let key = getObjectIdentifier(recordName: name, entityType: entity) else { return false }
        let snapshot = snapshots[entity] ?? committedRealmReadSnapshot(in: target)
        snapshots[entity] = snapshot
        guard let note = snapshot.object(ofType: type, forPrimaryKey: key) as? SoftDeletable,
              let mutation = snapshot.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name),
              pendingMutationIsEligibleForActiveTransport(mutation),
              let submitted = matchingSubmission(recordName: name, context: context, in: snapshot),
              submitted.candidateIdentity == item.comparisonBase?.submissionIdentity else { return false }
        return note.isDeleted == (item.record["isDeleted"] as? Bool)
    }

    @BigSyncBackgroundActor
    func validateCurrentUploadTargets(_ prepared: [PreparedRecordUpload]) throws {
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        var snapshots = [String: Realm]()
        var blocked: Set<String>?
        for item in prepared {
            let name = item.record.recordID.recordName
            if item.comparisonBase?.submissionIdentity != nil, !stagedNoteIsCurrent(item, snapshots: &snapshots) {
                throw RealmSwiftInboundTargetChangedError(recordName: name)
            }
            if realmObjectClass(name: item.record.recordType) is BigSyncInboundSemanticIdentityValidating.Type {
                guard let tracking = realmProvider?.persistenceRealm else { throw CancellationError() }
                if blocked == nil { blocked = identityQuarantinedRecordNames(in: committedRealmReadSnapshot(in: tracking)) }
                if blocked?.contains(name) == true { throw RealmSwiftInboundTargetChangedError(recordName: name) }
            }
        }
        try validateOwner()
    }

    @BigSyncBackgroundActor
    func validateCurrentDeletionTargets(_ prepared: [PreparedRecordDeletion],
                                        admittedRecords: [CKRecord.ID: CKRecord]?) throws {
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        guard let provider = realmProvider, let tracking = provider.persistenceRealm else {
            throw CancellationError()
        }
        let snapshot = committedRealmReadSnapshot(in: tracking)
        let blocked = identityQuarantinedRecordNames(in: snapshot)
        var targets = [String: Realm]()
        for item in prepared {
            guard let type = item.identityRecordType else { continue }
            let name = item.recordID.recordName
            guard !blocked.contains(name), item.recordID.zoneID == recordZoneID,
                  snapshot.object(ofType: SyncedEntity.self, forPrimaryKey: name)?.entityState == .deletedLocally,
                  preparedMutationIsCurrentForPreparation(recordName: name, entityType: type,
                      generation: item.generation, trackingReadSnapshot: snapshot, targetReadSnapshots: &targets) else {
                throw RealmSwiftInboundTargetChangedError(recordName: name)
            }
            // Legacy tracking-only deletions have no target identity. Let
            // saveChanges quarantine those rows individually before requiring
            // a surviving target at the final transport boundary.
            guard let admittedRecords else { continue }
            guard let target = targets[type],
                  let mutation = target.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name),
                  mutation.generation == item.generation, pendingMutationIsEligibleForActiveTransport(mutation),
                  pendingMutationTargetsDeletedObject(mutation, in: target),
                  let record = admittedRecords[item.recordID], record.recordType == type,
                  let model = realmObjectClass(name: type),
                  let validator = model as? BigSyncInboundSemanticIdentityValidating.Type,
                  let key = getObjectIdentifier(recordName: name, entityType: type),
                  let existing = target.object(ofType: model, forPrimaryKey: key) else {
                throw RealmSwiftInboundTargetChangedError(recordName: name)
            }
            try validator.validateInboundSemanticReplacement(record, existingObject: existing)
        }
        try validateOwner()
    }
}

extension RealmSwiftAdapter {
    /// Preparation persists the candidate before the caller can submit it.
    /// Repeated preparation replays that exact candidate, even after V2 typing.
    /// Only an observed accepted base or an explicit conflict decision retires it.
    @BigSyncBackgroundActor
    private func prepareContractUpload(
        record: CKRecord, generation: String?, comparisonBase: BigSyncPreparedRecordBase?
    ) async throws -> PreparedRecordUpload {
        let validateOwner = operationOwnerValidator()
        try validateOwner()
        guard let proof = comparisonBase, !proof.schemaSignature.isEmpty else {
            return .init(record: record, generation: generation, comparisonBase: comparisonBase)
        }
        guard let generation,
              let realm = realmProvider?.targetReaderRealmPerSchemaName[record.recordType],
              let type = realmObjectClass(name: record.recordType),
              let objectID = getObjectIdentifier(recordName: record.recordID.recordName, entityType: record.recordType) else {
            throw BigSyncRecordRebaseError.inconsistentReceipt(record.recordID.recordName)
        }
        try requireRecordEvidenceSchema(in: realm, entityType: record.recordType)
        var result: PreparedRecordUpload?
        let preparationCancellationGeneration = cancellationGeneration
        try await writeTargetRealmPreservingEvidenceCache(realm) {
            try validateOwner()
            try Task.checkCancellation()
            guard !cancelSync, cancellationGeneration == preparationCancellationGeneration,
                  recordRebaseContext == proof.context else { throw CancellationError() }
            try proof.context.validate(in: realm)
#if DEBUG
            try _testAfterUploadPreparationIdentityValidation?()
#endif
            try validateOwner()
            let name = record.recordID.recordName
            guard let pending = realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name),
                  pendingMutationIsEligibleForActiveTransport(pending),
                  pending.generation == generation,
                  let object = realm.object(ofType: type, forPrimaryKey: objectID),
                  !BigSyncRecordLifecycle.isPhysicalDeletion(object) else {
                throw RealmSwiftInboundTargetChangedError(recordName: name)
            }
            // Upgraded clients can still have a queued deletion with its old
            // text or context. Scrub it atomically with staging the marker.
            let deletingNote = (object as? SoftDeletable)?.isDeleted == true
                && BigSyncRecordLifecycle.usesVersionedNoteDeletion(type)
            let deletedText = deletingNote && (object["text"] as? String)?.isEmpty == false
                ? try BigSyncRecordFingerprint.fields(of: object)["text"] : nil
            if deletingNote { BigSyncRecordLifecycle.scrubDeletedNote(object) }
            guard try BigSyncRecordFingerprint.fields(of: object) == proof.fields else {
                throw RealmSwiftInboundTargetChangedError(recordName: name)
            }
            let rawBase = realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name)
            let base = rawBase.flatMap {
                ($0.namespace == proof.context.namespace || ($0.isComparisonInvalidated && $0.namespace.isEmpty))
                    ? $0 : nil
            }
            guard base?.revision == proof.revision else {
                throw RealmSwiftInboundTargetChangedError(recordName: name)
            }
            let compiledContract = try BigSyncCompiledRecordContract.compile(object)
            let store = BigSyncRecordEvidenceStore(context: proof.context, realm: realm)
            var supersededNoteDigest: String?
            if deletingNote {
                supersededNoteDigest = try store.admitPendingDeletion(record: record, generation: generation,
                    contract: compiledContract, revision: base?.revision)
            }
            if deletingNote, let base, !base.isComparisonInvalidated,
               compiledContract?.acceptsBaselineSignature(base.schemaSignature) == true,
               base.fields["isDeleted"] != proof.fields["isDeleted"], let text = base.fields["text"] {
                try store.rememberDeletedNoteText(text, record: record)
            }
            if let deletedText {
                try store.rememberDeletedNoteText(deletedText, record: record)
            }
            if let submitted = store.submission(recordName: name) {
                let signatureMatches = compiledContract?.acceptsBaselineSignature(submitted.schemaSignature)
                    ?? (submitted.schemaSignature == proof.schemaSignature)
                // A prior live save may have reached the server. Retain just
                // enough evidence to recognize it if its reply was lost.
                let submittedFields = Dictionary(uniqueKeysWithValues: submitted.fields.map { ($0.key, $0.value) })
                let supersededLiveNote = deletingNote && submittedFields["isDeleted"] != proof.fields["isDeleted"]
                if supersededLiveNote, signatureMatches, submitted.comparisonRevision == base?.revision {
                    _ = try validatedSubmissionRecord(submitted, recordID: record.recordID,
                        type: type, context: proof.context)
                    supersededNoteDigest = BigSyncRecordPayload.noteDigest(submittedFields)
                    if let text = submittedFields["text"] {
                        try store.rememberDeletedNoteText(text, record: record)
                    }
                }
                let outdatedMarker = deletingNote && !supersededLiveNote && submittedFields != proof.fields
                if outdatedMarker, signatureMatches, submitted.comparisonRevision == base?.revision,
                   submitted.payload.count <= BigSyncRecordEvidenceLimits.maximumRecordBytes,
                   supersededNoteDigest == nil {
                    // Replacing a prior marker must retain evidence of a
                    // superseded save whose successful reply may still arrive.
                    supersededNoteDigest = try? PropertyListDecoder()
                        .decode(BigSyncRecordPayload.self, from: submitted.payload).supersededNoteDigest
                }
                if !supersededLiveNote, !outdatedMarker, signatureMatches,
                   submitted.comparisonRevision == base?.revision {
                    let candidate = try validatedSubmissionRecord(submitted, recordID: record.recordID,
                        type: type, context: proof.context, materializeAssets: true)
                    result = .init(record: candidate, generation: submitted.generation,
                        comparisonBase: .init(context: proof.context, revision: submitted.comparisonRevision,
                                              fields: submittedFields, schemaSignature: submitted.schemaSignature,
                                              submissionIdentity: submitted.candidateIdentity),
                        requiresAcceptanceCheck: true)
                    try validateOwner()
                    return
                }
                // Retire superseded submissions cleanly across contract schema
                // upgrades, namespace rotations, and invalidated baselines.
                realm.delete(submitted)
            }
            try store.stage(record: record, generation: generation, proof: proof,
                            supersededNoteDigest: supersededNoteDigest)
            guard let submitted = store.submission(recordName: name) else {
                throw BigSyncRecordRebaseError.inconsistentReceipt(name)
            }
            result = .init(record: record, generation: generation, comparisonBase:
                .init(context: proof.context, revision: proof.revision, fields: proof.fields,
                      schemaSignature: proof.schemaSignature, submissionIdentity: submitted.candidateIdentity))
            try validateOwner()
        }
        try validateOwner()
        guard let result else { throw BigSyncRecordRebaseError.inconsistentReceipt(record.recordID.recordName) }
        return result
    }

    private func requireRecordEvidenceSchema(in realm: Realm, entityType: String) throws {
        let present = Set(realm.schema.objectSchema.map(\.className))
        guard BigSyncLocalRecordEvidence.objectTypes.allSatisfy({ present.contains($0.className()) }) else {
            throw BigSyncRecordContractError.missingEvidenceSchema(entityType)
        }
    }

    /// A durable target resolution is the authority for retiring its own
    /// quarantine. Replay finishes this tracking phase after a crash without
    /// claiming another inbound page or advancing any cursor.
    @BigSyncBackgroundActor
    @discardableResult
    private func retireResolvedRecordConflictQuarantines(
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
        let targetRealms = provider.targetReaderRealms ?? []
        let initialCommittedRealms = targetRealms.map { committedRealmReadSnapshot(in: $0) }
        var resolvedConflictIDs = Set<String>()
        var unresolvedRecordNames = Set<String>()
        for committedRealm in initialCommittedRealms {
            guard committedRealm.schema.objectSchema.contains(where: {
                $0.className == BigSyncRecordConflict.className()
            }) else { continue }
            for row in committedRealm.objects(BigSyncRecordConflict.self).where({
                $0.namespace == context.namespace && !$0.isResolved && !$0.isPreservationReceipt
            }) {
                unresolvedRecordNames.insert(row.recordName)
            }
        }
        for committedRealm in initialCommittedRealms {
            guard committedRealm.schema.objectSchema.contains(where: {
                $0.className == BigSyncRecordConflict.className()
            }) else { continue }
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
                guard committedRealm.schema.objectSchema.contains(where: {
                    $0.className == BigSyncRecordConflict.className()
                }) else { continue }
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
                guard committedRealm.schema.objectSchema.contains(where: {
                    $0.className == BigSyncRecordConflict.className()
                }) else { continue }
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
            guard realm.schema.objectSchema.contains(where: { $0.className == BigSyncRecordConflict.className() }),
                  let snapshot = realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: conflictID),
                  snapshot.namespace == context.namespace, !snapshot.isResolved else { continue }
            let name = snapshot.recordName, typeName = snapshot.entityType
            let record = try BigSyncRecordPayload.decode(snapshot.incomingPayload)
            try await writeTargetRealmPreservingEvidenceCache(realm) {
                try validateConflictAuthority()
                guard recordRebaseContext == context else { throw CancellationError() }
                try context.validate(in: realm)
                guard let previous = realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: conflictID),
                      !previous.isResolved, previous.namespace == context.namespace,
                      let type = realmObjectClass(name: typeName),
                      let id = getObjectIdentifier(recordName: name, entityType: typeName),
                      let object = realm.object(ofType: type, forPrimaryKey: id),
                      let pending = realm.object(ofType: BigSyncPendingMutation.self, forPrimaryKey: name),
                      pendingMutationIsEligibleForActiveTransport(pending),
                      let contract = try BigSyncCompiledRecordContract.compile(object) else {
                    throw BigSyncRecordContractError.staleConflict
                }
                let nextID = try preserveUnbasedConflict(record: record, object: object,
                    generation: pending.generation,
                    revision: realm.object(ofType: BigSyncRecordBaseline.self, forPrimaryKey: name)
                        .flatMap { ($0.namespace == context.namespace || ($0.isComparisonInvalidated && $0.namespace.isEmpty)) ? $0.revision : nil },
                    signature: contract.signature, context: context, in: realm)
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
    @BigSyncBackgroundActor
    func exportPreservedRecordConflicts() throws -> Data {
        guard let context = recordRebaseContext else { throw CancellationError() }
        var snapshots = [[String: Any]]()
        var identities = Set<String>()
        for realm in realmProvider?.targetReaderRealms ?? [] {
            guard realm.schema.objectSchema.contains(where: { $0.className == BigSyncRecordConflict.className() }) else { continue }
            let snapshot = committedRealmReadSnapshot(in: realm)
            for row in snapshot.objects(BigSyncRecordConflict.self).where({ $0.namespace == context.namespace && !$0.isPreservationReceipt }) {
                guard identities.insert(row.id).inserted else { continue }
                snapshots.append(["id": row.id, "recordName": row.recordName,
                    "entityType": row.entityType, "generation": row.generation,
                    "schemaSignature": row.schemaSignature, "reason": row.reason,
                    "createdAt": row.createdAt, "resolved": row.isResolved,
                    "localPayload": row.localPayload, "incomingPayload": row.incomingPayload])
            }
        }
        return try PropertyListSerialization.data(fromPropertyList:
            ["format": "BigSyncPreservedConflicts-v1", "records": snapshots], format: .binary, options: 0)
    }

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
            validateAuthority: validateConflictAuthority)
        try validateConflictAuthority()
        guard !retiredConflictIDs.isEmpty else { return }
        for realm in realmProvider?.targetReaderRealms ?? [] {
            guard realm.schema.objectSchema.contains(where: { $0.className == BigSyncRecordConflict.className() }) else { continue }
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
