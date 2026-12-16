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

    enum Admission {
        case submission
        case conflict(replacingID: String?)
    }

    mutating func admit(_ additionalBytes: Int, in realm: Realm,
                        as admission: Admission = .submission) throws {
        precondition(realm.isInWriteTransaction && additionalBytes >= 0)
        // Only submissions share a running total. Conflict admission owns
        // a fresh budget and must always check the current archive count.
        if case .conflict = admission { precondition(used == nil) }
        var replacementAllowance = 0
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
            // Every unresolved archive consumes storage, even when a newer
            // delivery for the same record is the only actionable review.
            // Only an explicit refresh retires one exact ID in this write.
            var conflicts = realm.objects(BigSyncRecordConflict.self).where {
                $0.namespace == context.namespace && !$0.isResolved && !$0.isPreservationReceipt
            }
            if case let .conflict(replacingID) = admission {
                if let replacingID {
                    guard let previous = realm.object(ofType: BigSyncRecordConflict.self, forPrimaryKey: replacingID),
                          previous.namespace == context.namespace, !previous.isResolved,
                          !previous.isPreservationReceipt else { throw BigSyncRecordContractError.staleConflict }
                    // A restored archive can already exceed today's limits.
                    // Never strand its current review if refresh does not
                    // increase the existing overage. New deliveries still stop.
                    replacementAllowance = previous.localPayload.count + previous.incomingPayload.count
                    conflicts = conflicts.where { $0.id != replacingID }
                } else if conflicts.count >= BigSyncRecordEvidenceLimits.maximumConflictCount {
                    throw BigSyncRecordContractError.evidenceCapacityExceeded
                }
            }
            for row in conflicts {
                total += row.localPayload.count + row.incomingPayload.count
            }
            used = total
        }
        guard let current = used, additionalBytes <= max(replacementAllowance, limit - current) else {
            throw BigSyncRecordContractError.evidenceCapacityExceeded
        }
        used = current + additionalBytes
    }
}
