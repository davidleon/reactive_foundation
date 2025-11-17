# Adaptive Sampling Logger Design Document

## Overview

The Adaptive Sampling Logger is a specialized logging system designed to help debug recursive issues like stack overflows by intelligently sampling log entries based on frequency and importance. It addresses the problem of excessive logging that can occur during recursive function calls by adaptively adjusting the sampling rate and implementing rate limiting.

## Key Features

### 1. Adaptive Sampling

The core innovation of this logger is its adaptive sampling mechanism, which dynamically adjusts how frequently each log location is recorded based on historical usage patterns:

- **Low Frequency Boost**: Log locations that are called infrequently (below `low_frequency_threshold`) are captured at 100% rate to ensure important but rare events are not missed
- **High Frequency Throttling**: Log locations called very frequently (above `high_frequency_threshold`) have their sampling rate automatically reduced to prevent log flooding
- **Gradual Adjustment**: Medium frequency log locations have their sampling rate adjusted gradually using a weighted average algorithm

### 2. Rate Limiting & Size Management

To prevent resource exhaustion and maintain system performance:

- **Per-Second Limit**: Maximum configurable bytes per second (default 128KB) to prevent overwhelming the I/O subsystem
- **File Rotation**: Log files are automatically rotated when they reach a configurable size (default 512KB) to maintain manageable file sizes
- **Total Volume Control**: Prevents excessive disk usage through automatic file rotation

### 3. Configurable Categories

The logger supports customizable log categories through a trait-based system:

- **User-Defined Enums**: Users can define their own category enums by implementing the `LogCategory` trait
- **Default Categories**: Common subsystem categories are provided out-of-the-box
- **Flexible Organization**: Logs can be organized by functional area, subsystem, or any user-defined classification

### 4. Smart Statistics

The logger maintains detailed runtime statistics for monitoring and optimization:

- **Per-Location Counters**: Tracks frequency of each log location using atomic operations for thread safety
- **Adaptive Rate Calculation**: Algorithm that balances between capturing important events and preventing overload
- **Runtime Statistics**: Access to current logging statistics for monitoring system behavior

## Architecture

### Core Components

1. **LoggerConfig**: Configuration struct controlling all behavior parameters
2. **AdaptiveLogger**: Main logger implementation with thread-safe operations
3. **LogStats**: Per-location statistics tracking
4. **LogCategory**: Trait for customizable log categories
5. **LogLevel**: Standard logging levels (Trace, Debug, Info, Warn, Error)

### Data Flow

1. Log request arrives with level, category, location, and message
2. AdaptiveLogger checks if logging is enabled and meets minimum level
3. Retrieves or creates statistics for the location
4. Updates counters and adjusts sampling rate based on frequency
5. Checks rate limiting (bytes per second)
6. Applies adaptive sampling decision
7. Formats and writes to file if approved
8. Updates global counters and checks for file rotation

## Configuration Parameters

- `min_level`: Minimum log level to capture (LogLevel enum)
- `low_frequency_threshold`: Below this count, logs are captured at high rate (default: 10)
- `high_frequency_threshold`: Above this count, logs are heavily throttled (default: 1000)
- `max_bytes_per_second`: Rate limit in bytes per second (default: 128KB)
- `max_bytes_per_file`: File rotation size (default: 512KB)
- `base_sampling_rate`: Starting sampling rate for medium-frequency logs (default: 0.1)

## Log Categories

Default categories provided:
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

## Implementation Details

### Thread Safety

- Uses `AtomicU64` and `AtomicBool` for counters to minimize locking overhead
- Employs `RwLock` for read-heavy workloads (statistics access)
- Uses `Mutex` only for file operations where exclusive access is required
- Thread-local random number generation for efficient sampling decisions

### Memory Efficiency

- Statistics are stored in a shared `HashMap` with `Arc` references
- Sampling rate adjustments use weighted averages to minimize memory allocations
- Log messages are written directly to files without buffering to reduce memory usage

### Performance Considerations

- Sampling decisions are made quickly using simple arithmetic operations
- File operations are batched where possible to improve I/O performance
- Rate limiting uses atomic operations for minimal performance impact
- Unused statistics are not allocated, keeping memory footprint low