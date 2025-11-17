# Adaptive Sampling Logger Usage Guide

## Getting Started

### Installation

Add the adaptive sampling logger to your `Cargo.toml`:

```toml
[dependencies]
adaptive_sampling_logger = "0.1"
```

Or for local development:

```toml
[dependencies]
adaptive_sampling_logger = { path = "../adaptive_sampling_logger" }
```

### Basic Setup

```rust
use adaptive_sampling_logger::*;

fn main() {
    // Initialize with default configuration
    let config = LoggerConfig::default();
    init_logger(config).expect("Failed to initialize logger");
    
    // Now you can use logging macros
    log_info!(LogCategory::Engine, "main_function", "Logger initialized successfully");
}
```

## Configuration

### Default Configuration

```rust
let config = LoggerConfig {
    min_level: LogLevel::Debug,          // Only log Debug level and above
    low_frequency_threshold: 10,         // Log all events < 10 occurrences at 100%
    high_frequency_threshold: 1000,      // Heavily throttle events > 1000 occurrences
    max_bytes_per_second: 128 * 1024,    // 128KB per second limit
    max_bytes_per_file: 512 * 1024,      // 512KB per file
    base_sampling_rate: 0.1,             // 10% sampling for medium frequency
};
```

### Custom Configuration

```rust
let config = LoggerConfig {
    min_level: LogLevel::Trace,          // Capture everything
    low_frequency_threshold: 5,          // More sensitive to rare events
    high_frequency_threshold: 500,       // Throttle sooner
    max_bytes_per_second: 64 * 1024,     // Lower rate limit (64KB/s)
    max_bytes_per_file: 256 * 1024,      // Smaller files (256KB)
    base_sampling_rate: 0.05,            // 5% base sampling
};
init_logger(config).unwrap();
```

## Logging Macros

### Basic Usage

```rust
// Different log levels with their typical use cases
log_trace!(LogCategory::Computation, "execute_method", "Entering execute method");
log_debug!(LogCategory::Engine, "property_change", "Property updated");
log_info!(LogCategory::Execution, "task_completed", "Task finished successfully");
log_warn!(LogCategory::Registry, "function_missing", "Function not found in registry");
log_error!(LogCategory::ErrorHandling, "execution_failed", "Execution failed with error");
```

### Formatted Messages

```rust
// Using format strings
log_debug!(LogCategory::Computation, "execute_method", 
    "Executing computation {} with {} dependencies", name, dep_count);

log_trace!(LogCategory::Engine, "property_update", 
    "Updating property {} from {} to {}", name, old_value, new_value);
```

## Custom Log Categories

### Defining Custom Categories

```rust
use adaptive_sampling_logger::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MyLogCategory {
    Database,
    Network,
    Cache,
    Authentication,
    BusinessLogic,
}

impl LogCategory for MyLogCategory {
    fn as_str(&self) -> &'static str {
        match self {
            MyLogCategory::Database => "Database",
            MyLogCategory::Network => "Network",
            MyLogCategory::Cache => "Cache",
            MyLogCategory::Authentication => "Authentication",
            MyLogCategory::BusinessLogic => "BusinessLogic",
        }
    }
    
    fn from_str(s: &str) -> Option<Self> {
        match s {
            "Database" => Some(MyLogCategory::Database),
            "Network" => Some(MyLogCategory::Network),
            "Cache" => Some(MyLogCategory::Cache),
            "Authentication" => Some(MyLogCategory::Authentication),
            "BusinessLogic" => Some(MyLogCategory::BusinessLogic),
            _ => None,
        }
    }
}
```

### Using Custom Categories

```rust
// Initialize with custom categories
let config = LoggerConfig::default();
let logger = AdaptiveLogger::<MyLogCategory>::new(config).unwrap();

// Use custom categories
logger.log(LogLevel::Info, MyLogCategory::Database, "db_connection", "Connected to database");
logger.log(LogLevel::Error, MyLogCategory::Network, "network_error", "Connection timeout");
```

## Debugging Recursive Issues

### Strategic Logging Placement

For debugging stack overflows, place logging at key recursion points:

```rust
// In recursive functions
fn recursive_function(depth: usize) {
    log_trace!(LogCategory::Computation, "recursive_function", 
        "Called with depth: {}", depth);
    
    if depth > MAX_DEPTH {
        log_error!(LogCategory::Computation, "recursive_function", 
            "Maximum recursion depth exceeded: {}", depth);
        return;
    }
    
    // ... function logic ...
    
    log_trace!(LogCategory::Computation, "recursive_function", 
        "Returning from depth: {}", depth);
}
```

### Monitoring Execution Flow

```rust
// Track execution paths that might cause recursion
log_debug!(LogCategory::Execution, "execute_computation", 
    "Starting execution of computation: {}", computation_name);

// Log before and after critical operations
log_trace!(LogCategory::Computation, "dependency_resolution", 
    "Resolving dependencies for: {}", computation_name);

// ... dependency resolution ...

log_trace!(LogCategory::Computation, "dependency_resolution", 
    "Dependencies resolved for: {}", computation_name);
```

## Advanced Features

### Runtime Statistics

```rust
// Get logging statistics to understand log patterns
if let Some(logger) = get_logger() {
    let stats = logger.get_stats();
    for (location, count) in stats {
        println!("Location: {} - Count: {}", location, count);
    }
}
```

### Conditional Logging

```rust
// Only log under certain conditions to reduce overhead
if cfg!(debug_assertions) {
    log_debug!(LogCategory::Computation, "debug_only", 
        "This only logs in debug builds");
}

// Log based on application state
if recursion_depth > THRESHOLD {
    log_warn!(LogCategory::Computation, "high_recursion", 
        "Recursion depth is high: {}", recursion_depth);
}
```

### Performance Considerations

```rust
// For very hot paths, use conditional compilation
#[cfg(debug_assertions)]
log_trace!(LogCategory::Execution, "hot_path", "Frequent operation");

// Or use the enabled check
if let Some(logger) = get_logger() {
    if logger.is_enabled() {
        // Only do expensive operations if logging is enabled
        let expensive_data = calculate_expensive_debug_info();
        log_debug!(LogCategory::Computation, "expensive_log", 
            "Debug info: {}", expensive_data);
    }
}
```

## Best Practices for Recursive Debugging

1. **Use Descriptive Location Names**: Include function names and context
2. **Log at Entry and Exit**: Track the flow of recursive calls
3. **Include Depth Information**: Help identify recursion depth
4. **Use Appropriate Categories**: Organize logs by subsystem
5. **Monitor High-Frequency Locations**: Watch for potential hotspots
6. **Log Critical State Changes**: Capture important state transitions

### Example for Computation Execution Debugging

```rust
impl Computation {
    pub async fn execute(&self) -> Result<Box<dyn CloneAny + 'static>, ComputationError> {
        log_debug!(LogCategory::Computation, "execute_start", 
            "Starting execution of computation: {}", self.name);
        
        // Check recursion depth or other conditions
        log_trace!(LogCategory::Computation, "execute_check", 
            "Checking recursion conditions for: {}", self.name);
        
        let result = match &self.function {
            ComputationFn::Sync(f) => {
                log_trace!(LogCategory::Computation, "execute_sync", 
                    "Executing sync function for: {}", self.name);
                f().await
            },
            ComputationFn::Async(f) => {
                log_trace!(LogCategory::Computation, "execute_async", 
                    "Executing async function for: {}", self.name);
                f().await
            },
        };
        
        log_debug!(LogCategory::Computation, "execute_complete", 
            "Completed execution of computation: {}", self.name);
        
        result
    }
}
```