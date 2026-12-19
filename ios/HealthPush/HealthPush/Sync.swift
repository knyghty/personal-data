import HealthKit
import UIKit

/// Observes every type in `Types`, and on each HealthKit wake sends what was added or deleted since the last
/// accepted push. Every wake is sent, even with no samples, so the push log shows how often iOS woke the app.
/// `@unchecked Sendable`: the push state is touched only on `queue`, and `entries` only on the main queue.
final class Sync: ObservableObject, @unchecked Sendable {
    static let shared = Sync()

    let store = HKHealthStore()

    /// Recent events, newest first, shown in the app and kept across launches.
    @Published private(set) var entries: [String] = UserDefaults.standard.stringArray(forKey: "log") ?? []

    private let queue = DispatchQueue(label: "sync")
    private var started = false
    private var running = false
    private var reasons: Set<String> = []
    private var completions: [() -> Void] = []

    /// Most samples one query returns; a type with more is read again in the same wake, up to `maxBatches` times.
    private let batch = 2000
    private let maxBatches = 5

    // MARK: Access and observers

    func requestAccess() async {
        guard HKHealthStore.isHealthDataAvailable() else {
            log("Health data is not available on this device")
            return
        }
        do {
            try await store.requestAuthorization(toShare: [], read: Set(Types.all))
            if UserDefaults.standard.object(forKey: "since") == nil {
                // Start a day back, so the first push is small; Health Auto Export already has the history.
                UserDefaults.standard.set(Date().addingTimeInterval(-86_400), forKey: "since")
            }
            Settings.authorized = true
            log("Health access requested")
            startObserving()
        } catch {
            log("Health access: \(error.localizedDescription)")
        }
    }

    func startObserving() {
        guard Settings.authorized, HKHealthStore.isHealthDataAvailable() else { return }
        let first = queue.sync { () -> Bool in
            defer { started = true }
            return !started
        }
        guard first else { return }
        for type in Types.all {
            let query = HKObserverQuery(sampleType: type, predicate: nil) { [weak self] _, completion, error in
                guard let self else {
                    completion()
                    return
                }
                if let error {
                    self.log("observer \(Self.short(type)): \(error.localizedDescription)")
                    completion()
                    return
                }
                self.request(reason: Self.short(type), completion: completion)
            }
            store.execute(query)
            store.enableBackgroundDelivery(for: type, frequency: .immediate) { [weak self] ok, error in
                if !ok {
                    self?.log("background delivery \(Self.short(type)): \(error?.localizedDescription ?? "refused")")
                }
            }
        }
    }

    /// Run a push now, from the app's button.
    func syncNow() {
        request(reason: "manual", completion: {})
    }

    // MARK: Coalescing wakes

    /// Several observers fire at once on a wake: queue them and run one push for all of them. HealthKit stops
    /// delivering if a completion handler is not called, so each is called once the push that covers it ends.
    private func request(reason: String, completion: @escaping () -> Void) {
        queue.async {
            self.reasons.insert(reason)
            self.completions.append(completion)
            if !self.running {
                self.runNext()
            }
        }
    }

    /// Must run on `queue`.
    private func runNext() {
        guard !completions.isEmpty else {
            running = false
            return
        }
        running = true
        let reasons = self.reasons
        let completions = self.completions
        self.reasons = []
        self.completions = []
        Task {
            await self.push(reasons: reasons)
            completions.forEach { $0() }
            self.queue.async { self.runNext() }
        }
    }

    // MARK: Push

    private func push(reasons: Set<String>) async {
        let (state, unlocked, task) = await MainActor.run { () -> (String, Bool, UIBackgroundTaskIdentifier) in
            let app = UIApplication.shared
            let task = app.beginBackgroundTask(withName: "push")
            let state: String
            switch app.applicationState {
            case .active: state = "active"
            case .inactive: state = "inactive"
            case .background: state = "background"
            @unknown default: state = "unknown"
            }
            return (state, app.isProtectedDataAvailable, task)
        }
        defer {
            Task { @MainActor in UIApplication.shared.endBackgroundTask(task) }
        }

        var samples: [[String: Any]] = []
        var deleted: [String] = []
        var errors: [String] = []
        var anchors: [String: HKQueryAnchor] = [:]
        let since = UserDefaults.standard.object(forKey: "since") as? Date ?? Date().addingTimeInterval(-86_400)
        let predicate = HKQuery.predicateForSamples(withStart: since, end: nil)

        for type in Types.all {
            var anchor = Self.anchor(for: type)
            for _ in 0..<maxBatches {
                do {
                    let (added, removed, next) = try await query(type, predicate: predicate, anchor: anchor)
                    samples += added.compactMap(Self.encode)
                    deleted += removed.map { $0.uuid.uuidString }
                    anchor = next
                    if let next { anchors[type.identifier] = next }
                    if added.count + removed.count < batch { break }
                } catch {
                    errors.append("\(Self.short(type)): \(error.localizedDescription)")
                    break
                }
            }
        }

        let token = Settings.token
        guard !token.isEmpty, let url = URL(string: Settings.url) else {
            log("\(Self.describe(reasons)): \(samples.count) samples, not sent: set the URL and token")
            return
        }
        let body: [String: Any] = [
            "app": "healthpush",
            "sent_at": Self.iso.string(from: Date()),
            "reasons": reasons.sorted(),
            "app_state": state,
            "protected_data": unlocked,
            "since": Self.iso.string(from: since),
            "samples": samples,
            "deleted": deleted,
            "errors": errors,
        ]
        var request = URLRequest(url: url, timeoutInterval: 25)
        request.httpMethod = "POST"
        request.setValue("application/json", forHTTPHeaderField: "Content-Type")
        request.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
        request.setValue("healthpush", forHTTPHeaderField: "automation-name")
        request.setValue(UUID().uuidString, forHTTPHeaderField: "session-id")
        do {
            request.httpBody = try JSONSerialization.data(withJSONObject: body)
            let (_, response) = try await URLSession.shared.data(for: request)
            let status = (response as? HTTPURLResponse)?.statusCode ?? 0
            if (200..<300).contains(status) {
                for (identifier, anchor) in anchors {
                    Self.save(anchor, for: identifier)
                }
                log("\(Self.describe(reasons)) [\(state)]: sent \(samples.count) samples, \(deleted.count) deleted"
                    + (errors.isEmpty ? "" : ", \(errors.count) errors"))
            } else {
                log("\(Self.describe(reasons)) [\(state)]: collector answered \(status)")
            }
        } catch {
            log("\(Self.describe(reasons)) [\(state)]: \(error.localizedDescription)")
        }
    }

    private func query(
        _ type: HKSampleType, predicate: NSPredicate, anchor: HKQueryAnchor?
    ) async throws -> ([HKSample], [HKDeletedObject], HKQueryAnchor?) {
        try await withCheckedThrowingContinuation { continuation in
            let query = HKAnchoredObjectQuery(
                type: type, predicate: predicate, anchor: anchor, limit: batch
            ) { _, added, removed, next, error in
                if let error {
                    continuation.resume(throwing: error)
                } else {
                    continuation.resume(returning: (added ?? [], removed ?? [], next))
                }
            }
            store.execute(query)
        }
    }

    // MARK: Encoding and storage

    private static let iso: ISO8601DateFormatter = {
        let formatter = ISO8601DateFormatter()
        formatter.formatOptions = [.withInternetDateTime, .withFractionalSeconds]
        return formatter
    }()

    private static func encode(_ sample: HKSample) -> [String: Any]? {
        var row: [String: Any] = [
            "type": short(sample.sampleType),
            "uuid": sample.uuid.uuidString,
            "start": iso.string(from: sample.startDate),
            "end": iso.string(from: sample.endDate),
            "source": sample.sourceRevision.source.name,
            "bundle": sample.sourceRevision.source.bundleIdentifier,
        ]
        if let model = sample.device?.model {
            row["device"] = model
        }
        if let quantity = sample as? HKQuantitySample, let metric = Types.metric(for: sample.sampleType) {
            row["value"] = quantity.quantity.doubleValue(for: metric.unit)
            row["unit"] = metric.unit.unitString
        } else if let category = sample as? HKCategorySample {
            row["value"] = category.value
        } else {
            return nil
        }
        return row
    }

    private static func short(_ type: HKObjectType) -> String {
        type.identifier
            .replacingOccurrences(of: "HKQuantityTypeIdentifier", with: "")
            .replacingOccurrences(of: "HKCategoryTypeIdentifier", with: "")
    }

    private static func describe(_ reasons: Set<String>) -> String {
        reasons.count > 3 ? "\(reasons.count) types" : reasons.sorted().joined(separator: ", ")
    }

    private static func anchor(for type: HKSampleType) -> HKQueryAnchor? {
        guard let data = UserDefaults.standard.data(forKey: "anchor.\(type.identifier)") else { return nil }
        return try? NSKeyedUnarchiver.unarchivedObject(ofClass: HKQueryAnchor.self, from: data)
    }

    private static func save(_ anchor: HKQueryAnchor, for identifier: String) {
        if let data = try? NSKeyedArchiver.archivedData(withRootObject: anchor, requiringSecureCoding: true) {
            UserDefaults.standard.set(data, forKey: "anchor.\(identifier)")
        }
    }

    func log(_ message: String) {
        let stamp = DateFormatter.localizedString(from: Date(), dateStyle: .short, timeStyle: .medium)
        DispatchQueue.main.async {
            self.entries.insert("\(stamp)  \(message)", at: 0)
            self.entries = Array(self.entries.prefix(200))
            UserDefaults.standard.set(self.entries, forKey: "log")
        }
    }
}
