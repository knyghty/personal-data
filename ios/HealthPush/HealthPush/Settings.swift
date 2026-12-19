import Foundation

/// The collector endpoint and its bearer token, kept in the app's own defaults.
enum Settings {
    static let defaultURL = "https://glimmering-voice-610.fly.dev/apple-health/ingest"

    static var url: String {
        get { UserDefaults.standard.string(forKey: "url") ?? defaultURL }
        set { UserDefaults.standard.set(newValue, forKey: "url") }
    }

    static var token: String {
        get { UserDefaults.standard.string(forKey: "token") ?? "" }
        set { UserDefaults.standard.set(newValue.trimmingCharacters(in: .whitespacesAndNewlines), forKey: "token") }
    }

    /// Set once the user granted (or was asked for) Health access, so launches start observing.
    static var authorized: Bool {
        get { UserDefaults.standard.bool(forKey: "authorized") }
        set { UserDefaults.standard.set(newValue, forKey: "authorized") }
    }
}
