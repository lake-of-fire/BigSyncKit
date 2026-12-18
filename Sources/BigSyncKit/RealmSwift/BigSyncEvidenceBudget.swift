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
    var rejections: SubmissionRejections?

    /// Local to one ordered selection. Realm reuses the native frozen handle
    /// for the same file and read version. Hold it strongly, never just its
    /// address. A miss (including eviction) always falls back to a fresh scan.
    final class SubmissionRejections {
        // Only a payload that fits on its own can justify draining other slots.
        var spaceConstrainedTypes = Set<String>()
        private var last: (snapshot: Realm, context: BigSyncRecordRebaseContext, bytes: Int?)?
#if DEBUG
        fileprivate(set) var scanCount = 0
#endif

        func remember(_ budget: BigSyncEvidenceBudget, in realm: Realm) {
            guard budget.used != nil else { return }
            // Reentrant model callbacks may have changed the live archive
            // inside the write being rolled back. Never cache its total.
            let snapshot = realm.freeze()
            if matches(snapshot, context: budget.context) { return }
            last = (snapshot, budget.context, nil)
        }

        private func matches(_ realm: Realm, context: BigSyncRecordRebaseContext) -> Bool {
            guard realm.isFrozen, let last, last.context == context else { return false }
            return ObjectiveCSupport.convert(object: realm) === ObjectiveCSupport.convert(object: last.snapshot)
        }

        /// Only skip a fresh candidate before opening a writer. A live
        /// transaction may already have retired evidence in a model callback.
        func bytes(in realm: Realm, context: BigSyncRecordRebaseContext) -> Int? {
            guard matches(realm, context: context), let last else { return nil }
            if let bytes = last.bytes { return bytes }
            // Count once on the first retry, using only committed rows.
#if DEBUG
            scanCount += 1
#endif
            var total = 0
            for row in last.snapshot.objects(BigSyncRecordSubmission.self) where row.namespace == context.namespace {
                total += row.payload.count
            }
            let conflicts = last.snapshot.objects(BigSyncRecordConflict.self).where {
                $0.namespace == context.namespace && !$0.isResolved && !$0.isPreservationReceipt
            }
            for row in conflicts {
                total += row.localPayload.count + row.incomingPayload.count
            }
            self.last?.bytes = total
            return total
        }
    }

    init(context: BigSyncRecordRebaseContext,
         limit: Int = BigSyncRecordEvidenceLimits.maximumRealmBytes) {
        self.context = context
        self.limit = limit
    }

    enum Admission {
        case submission(replacing: BigSyncRecordSubmission? = nil)
        case conflict(replacingID: String?)
    }

    mutating func invalidateTotal() { used = nil }

    mutating func admit(_ additionalBytes: Int, in realm: Realm,
                        as admission: Admission = .submission()) throws {
        precondition(realm.isInWriteTransaction && additionalBytes >= 0)
        // Only submissions share a running total. Conflict admission owns
        // a fresh budget and must always check the current archive count.
        if case .conflict = admission { precondition(used == nil) }
        var replacedBytes = 0
        if case let .submission(previous?) = admission {
            guard previous.namespace.utf8.elementsEqual(context.namespace.utf8) else {
                throw BigSyncRecordRebaseError.inconsistentReceipt(previous.recordName)
            }
            replacedBytes = previous.payload.count
        }
        var replacementAllowance = 0
        if used == nil {
            var total = 0
#if DEBUG
            rejections?.scanCount += 1
#endif
            var retired = [BigSyncRecordSubmission]()
            for row in realm.objects(BigSyncRecordSubmission.self) {
                if row.namespace == context.namespace {
                    total += row.payload.count
                } else if context.ownsArchive(namespace: row.namespace),
                          row.id == BigSyncRecordPayload.identity([row.namespace, row.recordName]) {
                    // Only sweep a verified historical slot. Damaged metadata
                    // could otherwise hide an active submission from a later
                    // sibling in this same write.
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
        // Reserve the net size before changing the old candidate. On a
        // miss, subsequent siblings still see the original archive total.
        guard let current = used, replacedBytes <= current,
              additionalBytes <= max(replacementAllowance, limit - (current - replacedBytes)) else {
            throw BigSyncRecordContractError.evidenceCapacityExceeded
        }
        used = current - replacedBytes + additionalBytes
    }
}
