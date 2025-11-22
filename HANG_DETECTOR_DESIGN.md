# Hang Detector Design Document Using Periodic Computation

## Overview
The Hang Detector is a specialized periodic computation that monitors the reactive system for potentially hanging computations. It samples active computations at regular intervals to identify circular dependencies and other conditions that might cause deadlocks or infinite loops, generating meaningful reports for debugging.

## Architecture

### Core Components

#### 1. HangDetector as Periodic Computation
The HangDetector itself is implemented as a periodic computation, leveraging the timing infrastructure for regular sampling of the system state.

```rust
struct HangDetector {
    sampling_interval: f64,           // How often to sample (in seconds)
    timeout_threshold: f64,           // Time threshold to consider computation hanging (in seconds)
    monitored_computations: HashMap<String, ComputationMonitor>,
    sample_history: Vec<SampleRecord>,
    is_active: AtomicBool,
}
```

#### 2. Computation Monitor
Tracks individual computations for potential hangs:
```rust
struct ComputationMonitor {
    computation_id: String,
    start_time: Instant,
    dependencies: Vec<String>,
    execution_state: ExecutionState,  // Idle, Running, Waiting
    last_activity: Instant,
}
```

#### 3. Sampling Mechanism
The HangDetector periodically samples the system state, tracking:
- Active computation execution times
- Dependency chain analysis
- Circular dependency detection
- Resource usage patterns

### Implementation Structure

#### Hang Detection Algorithm
1. **Sampling Phase**: Regularly sample active computations and their states
2. **Analysis Phase**: Analyze dependency chains and execution times
3. **Detection Phase**: Identify potential hang conditions
4. **Reporting Phase**: Generate meaningful diagnostic reports

#### Periodic Execution
As a periodic computation, the HangDetector:
- Runs at configured intervals using the PeriodicComputation infrastructure
- Uses loose timing mode (async-based) to minimize overhead
- Maintains system performance while monitoring

### Features

#### 1. Automatic Detection
- Identifies computations that exceed timeout thresholds
- Detects circular dependencies in reactive chains
- Monitors for resource exhaustion patterns

#### 2. Intelligent Analysis
- Dependency graph analysis to identify circular references
- Execution time analysis to detect performance issues
- Pattern recognition for common hang scenarios

#### 3. Meaningful Reports
- Detailed hang reports with computation chains
- Dependency visualization
- Suggested fixes and debugging information

#### 4. Configurable Sensitivity
- Adjustable timeout thresholds
- Configurable sampling rates
- Different sensitivity levels for different environments

## API Design

### HangDetector Creation
```rust
impl HangDetector {
    pub fn new(timeout_threshold: f64) -> Arc<Self> {
        // Use PeriodicComputationManager to schedule self as periodic task
        Arc::new(HangDetector {
            sampling_interval: 0.5,  // Sample every 500ms
            timeout_threshold,
            monitored_computations: HashMap::new(),
            sample_history: Vec::new(),
            is_active: AtomicBool::new(true),
        })
    }
    
    pub fn start_monitoring(&self, reactive_engine: Arc<ReactiveEngine>) -> Result<(), anyhow::Error> {
        // Register as periodic computation in the engine
        reactive_engine.add_periodic_computation(
            "hang_detector",
            Box::new({
                let detector = self.clone();
                let engine = reactive_engine.clone();
                move || Box::pin(async move {
                    detector.sample_system(&engine).await;
                    detector.analyze_sample().await;
                    detector.report_findings().await;
                })
            }),
            self.sampling_interval,
            PeriodicMechanism::AsyncBased  // Use async to minimize overhead
        );
        Ok(())
    }
}
```

### System Integration
```rust
impl ReactiveEngine {
    pub fn enable_hang_detection(&self, timeout: f64) -> Result<Arc<HangDetector>, anyhow::Error> {
        let detector = HangDetector::new(timeout);
        detector.start_monitoring(self.clone())?;
        Ok(detector)
    }
}
```

## Detection Mechanisms

### 1. Timeout Detection
- Track computation execution time
- Flag computations exceeding threshold
- Consider dependency chains when calculating time

### 2. Circular Dependency Detection
- Analyze dependency graphs for cycles
- Identify self-referencing computation chains
- Detect indirect circular references

### 3. Resource Starvation Monitoring
- Monitor for computations that never complete
- Track resource usage patterns
- Identify potential deadlocks

## Report Generation

### Hang Report Structure
```rust
struct HangReport {
    timestamp: SystemTime,
    detected_hangs: Vec<HangDetail>,
    dependency_chains: Vec<DependencyChain>,
    suggested_fixes: Vec<String>,
    system_state: SystemState,
}

struct HangDetail {
    computation_id: String,
    execution_time: f64,
    dependencies: Vec<String>,
    likely_cause: HangCause,
    severity: SeverityLevel,
}
```

### Report Content
- List of potentially hanging computations
- Dependency chain analysis showing circular references
- Suggested fixes and debugging steps
- System resource usage at time of detection
- Timeline of events leading to hang

## Safety & Error Handling

### Non-Intrusive Monitoring
- Hang detection should not interfere with normal execution
- Sampling should be fast and non-blocking
- Error in detection should not crash the system

### Resource Management
- Efficient memory usage for sample history
- Automatic cleanup of outdated samples
- Minimal CPU overhead for monitoring

## Integration with Existing Systems

### Reactive Engine Integration
- Automatic registration with engine lifecycle
- Proper cleanup during engine shutdown
- Integration with existing error reporting

### DSL Runtime Integration
- Monitoring of DSL computations
- Cross-DSL hang detection
- DSL-specific hang pattern recognition

## Implementation Roadmap

### Phase 1: Core Hang Detection
- Implement basic sampling mechanism
- Add timeout-based detection
- Create simple hang reports

### Phase 2: Circular Dependency Detection  
- Implement dependency graph analysis
- Add circular reference detection algorithms
- Enhance reports with dependency chains

### Phase 3: Advanced Analysis
- Add pattern recognition for common hang scenarios
- Implement resource starvation detection
- Create predictive hang warnings

### Phase 4: Advanced Reporting
- Develop interactive hang reports
- Add visualization of dependency chains
- Create automated fix suggestions

This design leverages the periodic computation infrastructure to create an intelligent, non-intrusive hang detection system that provides actionable insights for debugging reactive systems.