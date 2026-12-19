import SwiftUI
import UIKit

@main
struct HealthPushApp: App {
    @UIApplicationDelegateAdaptor(AppDelegate.self) private var delegate

    var body: some Scene {
        WindowGroup {
            ContentView()
        }
    }
}

final class AppDelegate: NSObject, UIApplicationDelegate {
    /// HealthKit relaunches the app in the background for new samples; the observers must be registered again on
    /// every launch, before this returns, or the delivery is dropped and HealthKit backs off.
    func application(
        _ application: UIApplication,
        didFinishLaunchingWithOptions launchOptions: [UIApplication.LaunchOptionsKey: Any]? = nil
    ) -> Bool {
        let background = application.applicationState == .background
        Sync.shared.log(background ? "launched in background" : "launched")
        Sync.shared.startObserving()
        return true
    }
}
