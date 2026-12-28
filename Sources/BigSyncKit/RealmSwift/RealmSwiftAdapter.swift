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
import Algorithms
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
    let issuerID: UUID
}

/// A comparison receipt admitted by the target transaction. Carry its exact
/// revision into both remaining acknowledgement phases; a rejected comparison
/// must never fall through to generation-only acknowledgement.
struct RealmSwiftAcceptedComparisonReceipt: Sendable {
    let context: BigSyncRecordRebaseContext
    let revision: String
}

/// Record identifiers prepared for one deletion attempt. The mutation
/// generations are captured immutably for generation-matched acknowledgement.
struct RealmSwiftPreparedDeletionBatch: @unchecked Sendable {
    let recordIDs: [CKRecord.ID]
    let prepared: [PreparedRecordDeletion]
    let matchingGenerations: [String: String]
    let issuerID: UUID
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

    /// Opt a custom wire representation into conflict resolution. Return true
    /// only for fields whose download hook decodes a CKAsset itself. The merge
    /// delegate receives the bytes before the hook can mutate the local row.
    /// Scalar Data properties need no opt-in.
    func handlesAssetInCustomMerge(propertyName: String, recordType: String) -> Bool
}

public extension RealmSwiftAdapterRecordProcessing {
    func handlesAssetInCustomMerge(propertyName: String, recordType: String) -> Bool { false }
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

#if DEBUG
struct ResultsChangeSet {
    var insertions: [String: (Set<String>, Date?)] = [:] // schemaName -> Set of insertions and latests explicitlyModifiedAt
    var modifications: [String: (Set<String>, Date?)] = [:] // schemaName -> Set of modification and latests explicitlyModifiedAts
    var trackedChangeHighWatermarks: [String: Date] = [:]
}

struct PendingObjectChange {
    let objectID: String
    let modifiedAt: Date?
    let explicitlyModifiedAt: Date?
}

#endif
struct RemoteDeletionSnapshot: Sendable {
    let recordName: String
    let entityType: String
    let objectIdentifier: String
}

struct TrackingMutationIdentity: Sendable {
    let generation: String
    let replicaBindingGenerationIdentifier: String?
}

struct RemoteRecordWriteCandidate {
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

#if DEBUG
func latestExplicitlyModifiedAt(in changes: [PendingObjectChange]) -> Date? {
    changes.compactMap(\.explicitlyModifiedAt).max()
}

#endif
func maxDate(_ lhs: Date?, _ rhs: Date?) -> Date? {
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

func decodedCloudKitMap(_ value: Any?) -> [String: Any]? {
    guard let data = value as? Data,
          let raw = try? PropertyListSerialization.propertyList(
            from: data,
            options: [],
            format: nil
          ), let dictionary = raw as? NSDictionary else { return nil }
    // Inspect Foundation's literal keys before bridging to Swift Dictionary,
    // whose canonical String equality can silently discard a stored member.
    let keys = dictionary.allKeys.compactMap { value -> String? in
        guard let key = value as? String,
              key.utf8.first != 0x24, !key.utf8.contains(0x2E) else {
            // Realm rejects leading "$" and any "." while inserting a key.
            return nil
        }
        return key
    }
    guard keys.count == dictionary.count,
          BigSyncStringIdentity.mapKeysAreUnambiguous(keys),
          let result = dictionary as? [String: Any],
          result.count == dictionary.count else { return nil }
    return result
}

func encodedCloudKitMap(_ value: [String: Any]) throws -> Data {
    try PropertyListSerialization.data(
        fromPropertyList: value,
        format: .binary,
        options: 0
    )
}

func bigSyncRealmCollectionElement(
    _ entry: Any,
    type: PropertyType
) -> CKRecordValue? {
    guard !(entry is NSNull) else { return nil }
    switch type {
    case .int:
        guard let number = entry as? NSNumber else { return nil }
        return NSNumber(value: number.int64Value)
    case .bool:
        guard let number = entry as? NSNumber else { return nil }
        return number.boolValue as CKRecordValue
    case .float:
        guard let number = entry as? NSNumber else { return nil }
        return number.floatValue as CKRecordValue
    case .double:
        guard let number = entry as? NSNumber else { return nil }
        return number.doubleValue as CKRecordValue
    case .string:
        if let url = entry as? URL { return url.absoluteString as CKRecordValue }
        if let string = entry as? String { return string as CKRecordValue }
        return nil
    case .data:
        return entry as? Data as CKRecordValue?
    case .date:
        return entry as? Date as CKRecordValue?
    case .UUID:
        guard let uuid = entry as? UUID else { return nil }
        return uuid.uuidString as CKRecordValue
    default:
        return nil
    }
}

func bigSyncEncodedRealmSequence(_ value: Any?, type: PropertyType) -> [CKRecordValue]? {
    guard let collection = (value as? RLMSwiftCollectionBase)?._rlmCollection else {
        return nil
    }
    var values = [CKRecordValue]()
    values.reserveCapacity(Int(collection.count))
    for index in 0..<collection.count {
        guard let converted = bigSyncRealmCollectionElement(collection[index], type: type) else {
            return nil
        }
        values.append(converted)
    }
    return values
}

func bigSyncEncodedRealmMap(_ value: Any?, type: PropertyType) -> [String: Any]? {
    guard let collection = value as? RLMSwiftCollectionBase,
          let map = collection._rlmCollection as? RLMDictionary<AnyObject, AnyObject> else {
        return nil
    }
    var result = [String: Any](minimumCapacity: Int(map.count))
    for rawKey in map.allKeys {
        guard let key = rawKey as? String,
              let entry = map.object(forKey: rawKey),
              let converted = bigSyncRealmCollectionElement(entry, type: type) else {
            return nil
        }
        result[key] = converted
    }
    return result
}

func usesStringEncodedIntegerTransport(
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

func objectIdentifier(
    fromCloudKitRecordName recordName: String,
    expectedEntityType: String
) -> String? {
    let prefix = expectedEntityType + "."
    guard recordName.utf8.starts(with: prefix.utf8) else { return nil }
    let suffix = recordName.utf8.dropFirst(prefix.utf8.count)
    guard !suffix.isEmpty else { return nil }
    return String(decoding: suffix, as: UTF8.self)
}

func objectIdentifier(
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
    static let mutationJournalRecoveryVersion = 2
    /// Namespace identity for clients that intentionally do not bind their
    /// dataset to a replica generation. Manabi always supplies a generation.
    static let unboundReplicaActivationIdentifier = "unbound-replica"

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

    let logger: Logging.Logger
    let acknowledgementIssuerID = UUID()

    @BigSyncBackgroundActor
    var cancelSync: Bool = false
    // New runs may prepare provenance after cancellation without enabling
    // normal setup or asynchronous journal forwarding ahead of that barrier.
    var isPreparingFencedMigration = false
    @BigSyncBackgroundActor
    var cancellationGeneration: UInt64 = 0
    @BigSyncBackgroundActor
    var activeAccountScopeIdentifier: String?
    @BigSyncBackgroundActor
    var activeContainerIdentifier = ""
    @BigSyncBackgroundActor
    var activeDatabaseScopeRawValue = CKDatabase.Scope.private.rawValue
    @BigSyncBackgroundActor
    var activeReplicaBindingGenerationIdentifier: String?

    lazy var persistentAssetManager: PersistentAssetManager = {
        PersistentAssetManager(
            identifier: "\(recordZoneID.ownerName).\(recordZoneID.zoneName).\(targetRealmConfigurations.map { $0.fileURL?.lastPathComponent ?? UUID().uuidString } .joined(separator: "-")).\(targetRealmConfigurations.map { $0.schemaVersion } .reduce(0, +))",
            rootDirectoryURL: assetDirectoryURL
        )
    }()
    private let assetDirectoryURL: URL?
    @BigSyncBackgroundActor
    var assetCleanupGeneration: UInt64 = 0
    @BigSyncBackgroundActor
    var activeUploadBatches = 0

    // A lookup, account check or modify operation may suspend with live
    // CKAsset URLs. A nested import is not terminal for those consumers.
    @BigSyncBackgroundActor
    func beginUploadBatchUse() { activeUploadBatches += 1 }

    @BigSyncBackgroundActor
    func endUploadBatchUse() { activeUploadBatches -= 1 }

    var realmProvider: RealmProvider?

    //    var collectionNotificationTokens = [NotificationToken]()
    //    var collectionNotificationTokens = Set<AnyCancellable>()
    //    var pendingTrackingUpdates = [ObjectUpdate]()
    var modelTypes = [String: Object.Type]()
    public internal(set) var hasChanges = false
    public internal(set) var hasChangesCount: Int?
    @BigSyncBackgroundActor
    var hasChangesNotificationSequence: UInt64 = 0

#if DEBUG
    var resultsChangeSet = ResultsChangeSet()

    var recentlyFetchedRecordModifiedAts = [String: Date]()

#endif
    var appForegroundCancellable: AnyCancellable?
    let immediateChecksSubject = PassthroughSubject<Void, Never>()
    @BigSyncBackgroundActor
    let realmChangesSubject = PassthroughSubject<Void, Never>()
    @BigSyncBackgroundActor
    var observedJournalRecordNames = [Int: Set<String>]()
    @BigSyncBackgroundActor
    var observedRealmChangesTask: Task<Void, Never>?
    @BigSyncBackgroundActor
    var observedRealmChangesTaskID: UUID?

    @BigSyncBackgroundActor
    var cancellables = Set<AnyCancellable>()
    @BigSyncBackgroundActor
    var targetRealmEvidenceVersionTokens = [ObjectIdentifier: NotificationToken]()
    let evidenceInspectionCache = BigSyncEvidenceInspectionCache()

#if DEBUG
    @RealmBackgroundActor
    var dummyRecordIdentifiers = Set<String>()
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
    var _testBeforeTrackingOwnershipWrite:
        (@BigSyncBackgroundActor @Sendable (Realm) throws -> Void)?
    var _testBeforePendingRelationshipTargetWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testBeforePendingRelationshipTrackingWrite:
        (@BigSyncBackgroundActor @Sendable () async throws -> Void)?
    var _testEvidenceByteLimit: Int?
    var _testUploadBudgetScanCount = 0
    var _testUploadMaterializations = 0
    var _testUploadStagingWrites = 0
    var _testBeforeSubmissionValidation: (() throws -> Void)?
    var _testAfterDeletionCandidateSelection:
        (@BigSyncBackgroundActor @Sendable () throws -> Void)?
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
    func beginJournalForwardingTraceOperation() -> UInt64 {
        guard _testJournalForwardingTrace != nil else { return 0 }
        journalForwardingTraceOperationSequence &+= 1
        return journalForwardingTraceOperationSequence
    }

    /// Synchronous, instance-scoped diagnostics; never suspends or changes admission.
    @BigSyncBackgroundActor
    func traceJournalForwarding(_ message: @autoclosure () -> String) {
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

    var isSetupInterrupted: Bool = false
    @BigSyncBackgroundActor
    var setupTask: Task<Void, Error>?
    @BigSyncBackgroundActor
    var setupGeneration = UUID()
    @BigSyncBackgroundActor
    var initialSetupTask: Task<Void, Never>?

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
    func resetSyncCaches(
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
#if DEBUG
            resultsChangeSet = ResultsChangeSet()
            recentlyFetchedRecordModifiedAts.removeAll(keepingCapacity: false)
#endif
            observedJournalRecordNames.removeAll(keepingCapacity: false)
            hasChanges = false
            hasChangesCount = 0
            assetCleanupGeneration &+= 1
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
    func identityQuarantinedRecordNames(in tracking: Realm) -> Set<String> {
        Set(activeIdentityQuarantines(in: tracking).lazy.filter {
            self.realmObjectClass(name: $0.entityType) is BigSyncInboundSemanticIdentityValidating.Type
        }.map(\.recordName))
    }

    @BigSyncBackgroundActor
    func unreceiptedIdentityObservations(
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
    func identityQuarantineEvidence(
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
    func inboundLiveResult(
        for record: CKRecord,
        ordinal: Int,
        disposition: InboundLiveDisposition,
        didApplyModelChange: Bool? = nil,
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
            didApplyModelChange: didApplyModelChange,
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
            let targetIdentity = BigSyncRealmConfiguration.facts(for: target).identity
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
    func pendingMutationIsEligibleForActiveTransport(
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
    func pendingMutationIsEligibleForActiveTransport(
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
    func trackingMutationIdentity(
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
    func trackingMutationIsEligibleForActiveTransport(
        _ entity: SyncedEntity
    ) -> Bool {
        entity.pendingReplicaBindingGenerationIdentifier
            == activeReplicaBindingGenerationIdentifier
    }

    @BigSyncBackgroundActor
    func transportEligiblePendingEntities(
        _ entities: Results<SyncedEntity>,
        excludingRecordNames: [String] = [],
        excludingTypes: Set<String> = []
    ) -> Results<SyncedEntity> {
        // Apply the same zone-local exclusion before choosing a priority,
        // counting a batch, or staging an archived submission for replay.
        var candidates = entities
        if !excludingTypes.isEmpty {
            let types = Array(excludingTypes)
            candidates = candidates.where { !$0.entityType.in(types) }
        }
        if !excludingRecordNames.isEmpty {
            candidates = candidates.where { !$0.identifier.in(excludingRecordNames) }
        }
        guard let activeReplicaBindingGenerationIdentifier else {
            return candidates.where {
                $0.pendingReplicaBindingGenerationIdentifier == nil
            }
        }
        return candidates.where {
            $0.pendingReplicaBindingGenerationIdentifier
                == activeReplicaBindingGenerationIdentifier
        }
    }

    @BigSyncBackgroundActor
    func transportEligiblePendingMutations(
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
    func validateInboundAccountScope(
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
    func inboundSemanticQuarantine(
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
    func inboundSemanticDeletionQuarantine(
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
    func preparedGenerationIsEligibleForActiveTransport(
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
        return scopedTargetGenerationIsEligibleForActiveTransport(
            recordName: recordName, entityType: entityType, generation: generation,
            targetReadSnapshot: targetReadSnapshot
        )
    }

    @BigSyncBackgroundActor
    func scopedTargetGenerationIsEligibleForActiveTransport(
        recordName: String, entityType: String, generation: String,
        targetReadSnapshot: Realm?
    ) -> Bool {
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
        ), mutation.entityType == entityType, mutation.generation == generation else {
            return false
        }
        return pendingMutationIsEligibleForActiveTransport(mutation)
    }

    @BigSyncBackgroundActor
    func preparedMutationIsCurrentForPreparation(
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
        if BigSyncRealmConfiguration.facts(for: targetSnapshot).hasJournal,
           let mutation = targetSnapshot.object(ofType: BigSyncPendingMutation.self,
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

    var ownedEntityTypeNames: Set<String> {
        Set(modelTypes.keys).subtracting(excludedClassNames)
    }

    func isOwnedEntityType(_ entityType: String) -> Bool {
        modelTypes[entityType] != nil
            && !excludedClassNames.contains(entityType)
    }

    @BigSyncBackgroundActor
    private func reconcilePersistedTrackingOwnership(
        in persistenceRealm: Realm
    ) async throws {
        let validateOwner = operationOwnerValidator()
        let owned = Array(ownedEntityTypeNames)
        func unownedEntities(in realm: Realm) -> Results<SyncedEntity> {
            let entities = realm.objects(SyncedEntity.self)
            return owned.isEmpty ? entities : entities.filter("NOT (entityType IN %@)", owned)
        }

        // Probe with a native query. A large, fully owned tracking table should
        // not materialize a Swift object per row or acquire the write lock.
        let needsCleanup = unownedEntities(in: committedRealmReadSnapshot(in: persistenceRealm)).first != nil
        try validateOwner()
        guard needsCleanup else { return }
#if DEBUG
        try _testBeforeTrackingOwnershipWrite?(persistenceRealm)
#endif
        let retiredCount = try await persistenceRealm.asyncWritePreservingOwnership {
            try validateOwner()
            // Re-evaluate ownership after writer admission. Realm nullifies the
            // deleted objects' links, so a replacement with the same identifier
            // keeps its own deferred relationships.
            let retired = unownedEntities(in: persistenceRealm)
            let count = retired.count
            persistenceRealm.delete(retired)
            try validateOwner()
            persistenceRealm.delete(persistenceRealm.objects(PendingRelationship.self)
                .filter("forSyncedEntity == nil"))
            try validateOwner()
            return count
        }
        try validateOwner()
        logger.info("QSCloudKitSynchronizer >> Retired \(retiredCount) tracking records for unowned model types")
    }

    @BigSyncBackgroundActor
    func mutationJournalRecoveryMarkerIDs() -> Set<String> {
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

}
