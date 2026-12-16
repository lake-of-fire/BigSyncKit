import Foundation
import RealmSwift

enum BigSyncRecordEvidenceLimits {
    // Realm Core ArrayBlob::max_binary_size. A single archived property,
    // including the keyed archive and plist overhead, must fit one blob.
    static let maximumRecordBytes = 0xFFFFF8 - 8
    static let maximumRealmBytes = 256 * 1024 * 1024
    static let maximumConflictCount = 512
    static let maximumPreservationReceiptCount = 4096
}

/// Stack-local to a single synchronous target write. Never reuse a total
/// across Realm versions. Accessing managed Data.count copies the entire
/// blob in Realm Swift, so scan once and account for subsequent deltas.
struct BigSyncEvidenceBudget {
    let context: BigSyncRecordRebaseContext
    let limit: Int
    private(set) var used: Int?
    init(context: BigSyncRecordRebaseContext,
         limit: Int = BigSyncRecordEvidenceLimits.maximumRealmBytes) {
        self.context = context
        self.limit = limit
    }

    mutating func retire(_ submission: BigSyncRecordSubmission, in realm: Realm) {
        precondition(realm.isInWriteTransaction && submission.namespace == context.namespace)
        if let current = used { used = current - submission.payload.count }
        realm.delete(submission)
    }

    mutating func admit(_ additionalBytes: Int, in realm: Realm,
                        replacingReviewFor name: String? = nil) throws {
        precondition(realm.isInWriteTransaction && additionalBytes >= 0)
        if used == nil {
            var total = 0
            var retired = [BigSyncRecordSubmission]()
            for row in realm.objects(BigSyncRecordSubmission.self) {
                if row.namespace == context.namespace {
                    total += row.payload.count
                } else if context.ownsArchive(namespace: row.namespace) {
                    // Obsolete transport authority. Conflict archives remain
                    // exportable even after a restore rotates the binding.
                    retired.append(row)
                }
            }
            if !retired.isEmpty { realm.delete(retired) }
            // Replacing the one active review must still be possible at
            // capacity. Older snapshots remain in the recovery archive.
            let active = BigSyncConflictReview.currentRows(in: realm, namespace: context.namespace)
            if name != nil && active.lazy.filter({ $0.recordName != name }).count
                >= BigSyncRecordEvidenceLimits.maximumConflictCount {
                throw BigSyncRecordContractError.evidenceCapacityExceeded
            }
            for row in active where row.recordName != name {
                total += row.localPayload.count + row.incomingPayload.count
            }
            used = total
        }
        guard let current = used, additionalBytes <= limit - current else {
            throw BigSyncRecordContractError.evidenceCapacityExceeded
        }
        used = current + additionalBytes
    }
}
