import Foundation
import ObjectiveC
import RealmSwift

/// Immutable facts for the lifetime of one native Realm handle. A reopened
/// file, frozen snapshot or replacement provider gets its own handle. Never
/// cache a live registration, journal identity, account or write authority.
final class BigSyncRealmConfiguration: Sendable {
    let identity: String
    /// Byte-exact canonical identity resolving filesystem symlinks on an
    /// already-opened Realm handle, used by process-local replacement fences.
    let canonicalIdentity: Data
    let schemaNames: Set<String>
    let hasExplicitTypes: Bool
    let hasRecordBaselines: Bool
    let hasCompleteEvidence: Bool
    let hasJournal: Bool
    let hasSubmissions: Bool
    let hasConflicts: Bool
    let readOnly: Bool

    private init(_ realm: Realm) {
        // In Reader's Realm fork this getter copies every schema and property.
        let configuration = realm.configuration
        identity = BigSyncMutationTrackingRegistry.identity(for: configuration)
        if let inMemoryIdentifier = configuration.inMemoryIdentifier {
            canonicalIdentity = Data(("memory:" + inMemoryIdentifier).utf8)
        } else if let fileURL = configuration.fileURL {
            canonicalIdentity = Data(("file:" + fileURL.resolvingSymlinksInPath().standardizedFileURL.path).utf8)
        } else {
            canonicalIdentity = Data("default".utf8)
        }
        readOnly = configuration.readOnly
        let names = Set(realm.schema.objectSchema.map(\.className))
        schemaNames = names
        let explicitTypes = configuration.objectTypes
        hasExplicitTypes = explicitTypes != nil
        hasSubmissions = names.contains(BigSyncRecordSubmission.className())
        hasConflicts = names.contains(BigSyncRecordConflict.className())
        hasJournal = names.contains(BigSyncPendingMutation.className())
        hasRecordBaselines = explicitTypes?.contains { $0.className() == BigSyncRecordBaseline.className() } == true
            && names.contains(BigSyncRecordBaseline.className())
        hasCompleteEvidence = BigSyncLocalRecordEvidence.objectTypes.allSatisfy {
            names.contains($0.className())
        }
    }

    static func facts(for realm: Realm) -> BigSyncRealmConfiguration {
        let handle = ObjectiveCSupport.convert(object: realm)
        let key = Unmanaged.passUnretained(BigSyncRealmConfiguration.self as AnyObject).toOpaque()
        if let facts = objc_getAssociatedObject(handle, key) as? BigSyncRealmConfiguration {
            return facts
        }
        let facts = BigSyncRealmConfiguration(realm)
        // Only a frozen handle can race on first access. Both immutable
        // results describe the exact same handle. There is no back-reference.
        objc_setAssociatedObject(handle, key, facts, .OBJC_ASSOCIATION_RETAIN)
        return facts
    }
}
