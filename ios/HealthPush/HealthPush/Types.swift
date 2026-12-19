import HealthKit

/// A quantity type to read and the unit its values are sent in.
struct Metric {
    let identifier: HKQuantityTypeIdentifier
    let unit: HKUnit
    var type: HKQuantityType { HKQuantityType(identifier) }
}

enum Types {
    static let metrics: [Metric] = [
        Metric(identifier: .heartRate, unit: HKUnit(from: "count/min")),
        Metric(identifier: .restingHeartRate, unit: HKUnit(from: "count/min")),
        Metric(identifier: .walkingHeartRateAverage, unit: HKUnit(from: "count/min")),
        Metric(identifier: .heartRateVariabilitySDNN, unit: .secondUnit(with: .milli)),
        Metric(identifier: .respiratoryRate, unit: HKUnit(from: "count/min")),
        Metric(identifier: .oxygenSaturation, unit: .percent()),
        Metric(identifier: .stepCount, unit: .count()),
        Metric(identifier: .distanceWalkingRunning, unit: .meter()),
        Metric(identifier: .flightsClimbed, unit: .count()),
        Metric(identifier: .activeEnergyBurned, unit: .kilocalorie()),
        Metric(identifier: .basalEnergyBurned, unit: .kilocalorie()),
        Metric(identifier: .appleExerciseTime, unit: .minute()),
        Metric(identifier: .appleStandTime, unit: .minute()),
        Metric(identifier: .vo2Max, unit: HKUnit(from: "ml/kg*min")),
        Metric(identifier: .bodyMass, unit: .gramUnit(with: .kilo)),
    ]

    static let sleep = HKCategoryType(.sleepAnalysis)

    static var all: [HKSampleType] { metrics.map(\.type) + [sleep] }

    static func metric(for type: HKSampleType) -> Metric? {
        metrics.first { $0.type == type }
    }
}
