//
//  PersistentAssetManager.swift
//  Pods-CoreDataExample
//
//  Created by Manuel Entrena on 25/04/2019.
//

import CryptoKit
import Darwin
import Foundation

class PersistentAssetManager {
    let identifier: String
    let rootDirectoryURL: URL?

    init(identifier: String, rootDirectoryURL: URL? = nil) {
        self.identifier = identifier
        self.rootDirectoryURL = rootDirectoryURL
    }

    fileprivate struct AssetKey: Hashable {
        let recordID: String
        let propertyName: String
        let digest: String
    }

    // A preparation window can be rejected even after it has written files.
    // Only its newly created, unshared files are eligible for early cleanup.
    final class PreparationWindow {
        fileprivate var files = [AssetKey: URL]()

        // The preparing task alone appends keys (synchronously via store).
        // Skip queue traffic and record-name allocation on asset-free windows.
        var hasClaims: Bool { !files.isEmpty }
    }

    private struct CachedAsset {
        let url: URL
        // nil once any caller needs the file through terminal cleanup.
        var provisionalClaims: Int?
    }

    private var cachedAssets: [AssetKey: CachedAsset] = [:]
    private var resolvedAssetDirectory: URL?
    private var stagingSlot: (directory: URL, lock: FileHandle)?
    private let cacheQueue = DispatchQueue(label: "PersistentAssetManager.Cache")
    
    private func assetDirectoryLocked() throws -> URL {
        if let resolvedAssetDirectory {
            return resolvedAssetDirectory
        }
        if let stagingSlot {
            try FileManager.default.createDirectory(at: stagingSlot.directory, withIntermediateDirectories: true)
            resolvedAssetDirectory = stagingSlot.directory
            return stagingSlot.directory
        }
        let defaultRootURL = FileManager.default.urls(
            for: .applicationSupportDirectory,
            in: .userDomainMask
        )[0].appendingPathComponent("CloudKitAssets")
        var namespace = (rootDirectoryURL ?? defaultRootURL)
            .appendingPathComponent(identifier)
        
        try FileManager.default.createDirectory(at: namespace, withIntermediateDirectories: true)
        var resourceValues = URLResourceValues()
        resourceValues.isExcludedFromBackup = true
        try? namespace.setResourceValues(resourceValues)

        // Adapters with the same namespace may both have live uploads. Keep
        // each slot leased until its manager is released, including across
        // terminal cleanup. The OS releases the lock if the process exits.
        var number = 0
        while true {
            let lockURL = Self.slotLockURL(in: namespace, number: number)
            if let lock = try Self.tryAcquireSlotLock(at: lockURL, create: true) {
                let directory = Self.slotDirectory(in: namespace, number: number)
                try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
                Self.removeStagedFiles(in: directory)
                stagingSlot = (directory, lock)
                resolvedAssetDirectory = directory
                Self.reclaimAbandonedSlots(in: namespace, excluding: number)
                return directory
            }
            number += 1
        }
    }

    private static let slotPrefix = ".asset-owner-"

    private static func slotLockURL(in namespace: URL, number: Int) -> URL {
        namespace.appendingPathComponent("\(slotPrefix)\(number).lock")
    }

    private static func slotDirectory(in namespace: URL, number: Int) -> URL {
        // Slot zero reuses the original flat directory and reclaims any files
        // left there by earlier versions.
        number == 0 ? namespace : namespace.appendingPathComponent("\(slotPrefix)\(number)", isDirectory: true)
    }

    private static func tryAcquireSlotLock(at url: URL, create: Bool) throws -> FileHandle? {
        let flags = O_RDWR | O_CLOEXEC | O_NOFOLLOW | (create ? O_CREAT : 0)
        let descriptor = Darwin.open(url.path, flags, S_IRUSR | S_IWUSR)
        guard descriptor >= 0 else {
            throw POSIXError(POSIXErrorCode(rawValue: errno) ?? .EIO)
        }
        if bigSyncFlock(descriptor, LOCK_EX | LOCK_NB) == 0 {
            return FileHandle(fileDescriptor: descriptor, closeOnDealloc: true)
        }
        let error = errno
        _ = Darwin.close(descriptor)
        if error == EWOULDBLOCK || error == EAGAIN { return nil }
        throw POSIXError(POSIXErrorCode(rawValue: error) ?? .EIO)
    }

    private static func reclaimAbandonedSlots(in namespace: URL, excluding currentNumber: Int) {
        // Slot lock files stay in place, so the first missing file marks the
        // end of the allocated slots. Clean only after acquiring that slot.
        var number = 0
        while true {
            let lockURL = slotLockURL(in: namespace, number: number)
            guard FileManager.default.fileExists(atPath: lockURL.path) else { return }
            if number != currentNumber, let lock = try? tryAcquireSlotLock(at: lockURL, create: false) {
                withExtendedLifetime(lock) {
                    removeStagedFiles(in: slotDirectory(in: namespace, number: number))
                }
            }
            number += 1
        }
    }
    
    func store(data: Data, forRecordID recordID: String, propertyName: String,
               window: PreparationWindow? = nil) throws -> URL {
        let digest = Self.digestString(for: data)
        let cacheKey = AssetKey(recordID: recordID, propertyName: propertyName, digest: digest)
        return try cacheQueue.sync {
            if let cached = cachedAssets[cacheKey] {
                if FileManager.default.fileExists(atPath: cached.url.path) {
                    if let claims = cached.provisionalClaims {
                        if let window {
                            if window.files[cacheKey] != cached.url {
                                window.files[cacheKey] = cached.url
                                cachedAssets[cacheKey]?.provisionalClaims = claims + 1
                            }
                        } else {
                            cachedAssets[cacheKey]?.provisionalClaims = nil
                        }
                    }
                    return cached.url
                }
                cachedAssets.removeValue(forKey: cacheKey)
            }

            let unique = ProcessInfo.processInfo.globallyUniqueString
            let fileName = "\(Self.fileNamePrefix(forRecordID: recordID))_\(unique)"
            var url = try assetDirectoryLocked().appendingPathComponent(fileName)
            do {
                try data.write(to: url, options: .atomicWrite)
            } catch {
                resolvedAssetDirectory = nil
                throw error
            }
            var values = URLResourceValues()
            values.isExcludedFromBackup = true
            try? url.setResourceValues(values)
            cachedAssets[cacheKey] = CachedAsset(url: url, provisionalClaims: window == nil ? nil : 1)
            window?.files[cacheKey] = url
            return url
        }
    }

    func finish(_ window: PreparationWindow, keeping fileNames: Set<String>) {
        cacheQueue.sync {
            for (key, url) in window.files {
                guard let cached = cachedAssets[key], cached.url == url,
                      let claims = cached.provisionalClaims else { continue }
                if fileNames.contains(url.lastPathComponent) {
                    cachedAssets[key]?.provisionalClaims = nil
                } else if claims > 1 {
                    cachedAssets[key]?.provisionalClaims = claims - 1
                } else {
                    _ = unlink(url.path)
                    cachedAssets.removeValue(forKey: key)
                }
            }
            window.files.removeAll()
        }
    }

    private static func digestString(for data: Data) -> String {
        let digest = SHA256.hash(data: data)
        return digest.map { String(format: "%02x", $0) }.joined()
    }

    static func fileNamePrefix(forRecordID recordID: String) -> String {
        "record-" + digestString(for: Data(recordID.utf8))
    }
    
    /// Removes materialized CKAsset files after the synchronization operation
    /// that owned them has reached a terminal import boundary. Pending Realm
    /// data remains the source of truth and will rematerialize an asset for the
    /// next prepared generation. Keeping every historical file for a pending
    /// record causes unbounded growth during repeated offline edits.
    func clearAssetFiles() {
        cacheQueue.sync {
            if let directory = try? assetDirectoryLocked() {
                Self.removeStagedFiles(in: directory)
            }
            cachedAssets.removeAll(keepingCapacity: false)
        }
    }

    private static func removeStagedFiles(in directoryURL: URL) {
        // POSIX enumeration avoids unrelated volume metadata discovery during
        // a sync or reset. Keep the lease files and other owners' directories.
        guard let directory = opendir(directoryURL.path) else { return }
        defer { closedir(directory) }

        let nameCapacity = MemoryLayout.size(ofValue: dirent().d_name)
        while let entry = readdir(directory) {
            let fileName = withUnsafePointer(to: &entry.pointee.d_name) {
                $0.withMemoryRebound(to: CChar.self, capacity: nameCapacity) {
                    String(cString: $0)
                }
            }
            guard fileName.hasPrefix("record-") else { continue }
            _ = unlink(directoryURL.appendingPathComponent(fileName).path)
        }
    }
}
