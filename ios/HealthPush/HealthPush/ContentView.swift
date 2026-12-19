import SwiftUI

struct ContentView: View {
    @ObservedObject private var sync = Sync.shared
    @State private var url = Settings.url
    @State private var token = Settings.token

    var body: some View {
        NavigationStack {
            Form {
                Section("Collector") {
                    TextField("URL", text: $url)
                        .textInputAutocapitalization(.never)
                        .autocorrectionDisabled()
                        .keyboardType(.URL)
                        .onChange(of: url) { _, value in Settings.url = value }
                    SecureField("Token (APPLE_HEALTH_SECRET)", text: $token)
                        .onChange(of: token) { _, value in Settings.token = value }
                }
                Section {
                    Button("Allow Health access") {
                        Task { await sync.requestAccess() }
                    }
                    Button("Sync now") {
                        sync.syncNow()
                    }
                }
                Section("Log") {
                    ForEach(Array(sync.entries.enumerated()), id: \.offset) { _, entry in
                        Text(entry)
                            .font(.caption.monospaced())
                    }
                }
            }
            .navigationTitle("Health Push")
        }
    }
}
