# Adaptive Sampling Logger

A specialized logging system designed to help debug recursive issues like stack overflows by intelligently sampling log entries based on frequency and importance.

## Features

- **Adaptive Sampling**: Automatically adjusts logging frequency based on how often each location is called
- **Rate Limiting**: Controls log volume with per-second (128KB default) and per-file (512KB default) limits
- **Configurable Categories**: Organized logging by subsystem (Computation, Engine, Property, etc.)
- **Smart Statistics**: Tracks log frequency and adjusts sampling rates dynamically

## Usage

Add to your `Cargo.toml`:

```toml
[dependencies]
adaptive_sampling_logger = { path = "../adaptive_sampling_logger" }
```

Initialize the logger:

```rust
use adaptive_sampling_logger::*;

fn main() {
    let config = LoggerConfig::default();
    init_logger(config).expect("Failed to initialize logger");
    
    log_info!(LogCategory::Engine, "main_function", "Logger initialized");
}
```

## Configuration

```rust
let config = LoggerConfig {
    min_level: LogLevel::Debug,
    low_frequency_threshold: 10,         // Log all events < 10 occurrences at 100%
    high_frequency_threshold: 1000,      // Heavily throttle events > 1000 occurrences
    max_bytes_per_second: 128 * 1024,    // 128KB per second limit
    max_bytes_per_file: 512 * 1024,      // 512KB per file
    base_sampling_rate: 0.1,             // 10% sampling for medium frequency
};
```

## Log Categories

- `Computation`: Computation execution and management
- `Engine`: Reactive engine operations
- `Promise`: Promise-related operations
- `Property`: Reactive property operations
- `Execution`: Task execution services
- `Snapshot`: Snapshot and serialization
- `Registry`: Function registry operations
- `Concurrency`: Concurrency management
- `IO`: I/O operations
- `Lifecycle`: Component lifecycle events
- `Monitoring`: System monitoring
- `ErrorHandling`: Error processing and propagation

## Benefits for Debugging Recursive Issues

1. **Prevents Log Flooding**: Adaptive sampling prevents terabytes of logs from recursive calls
2. **Captures Pattern Changes**: Can show how recursion patterns change over time
3. **Identifies Hotspots**: High-frequency logs can reveal where recursion gets stuck
4. **Traces Execution Path**: Can show the sequence of calls leading to recursion
5. **Resource Protection**: Rate limiting ensures logging doesn't cause additional problems