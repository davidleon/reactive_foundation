//! Adaptive Sampling Logger
//! 
//! A specialized logging system designed to help debug recursive issues like stack overflows
//! by intelligently sampling log entries based on frequency and importance. It addresses the 
//! problem of excessive logging that can occur during recursive function calls by adaptively 
//! adjusting the sampling rate and implementing rate limiting.
//! 
//! # Features
//! 
//! - **Adaptive Sampling**: Automatically adjusts logging frequency based on how often each location is called
//! - **Rate Limiting**: Controls log volume with per-second (128KB default) and per-file (512KB default) limits
//! - **Configurable Categories**: Customizable log categories via user-defined enums
//! - **Thread-Safe**: Designed for concurrent use with atomic operations and minimal locking
//! - **Low Overhead**: Efficient sampling decisions with minimal performance impact
//! 
//! # Examples
//! 
//! Basic usage:
//! 
//! ```rust
//! use adaptive_sampling_logger::*;
//! 
//! // Initialize with default config
//! let config = LoggerConfig::default();
//! init_logger(config).unwrap();
//! 
//! // Use macros for different log levels
//! log_debug!(DefaultLogCategory::Computation, "execute_method", "Starting execution");
//! log_trace!(DefaultLogCategory::Engine, "property_change", "Property changed to {}", 42);
//! ```

use std::collections::HashMap;
use std::sync::{Arc, RwLock, atomic::{AtomicU64, AtomicBool, Ordering}};
use std::time::{SystemTime, UNIX_EPOCH, Duration};
use std::fs::{OpenOptions, File};
use std::io::Write;
use std::sync::Mutex;
use std::cell::Cell;

/// Log levels following standard severity ordering
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum LogLevel {
    /// Most verbose level, detailed tracing information
    Trace = 0,
    /// Debugging information, useful for diagnosing problems
    Debug = 1,
    /// General information about program execution
    Info = 2,
    /// Warning conditions that may indicate problems
    Warn = 3,
    /// Error conditions that prevent normal operation
    Error = 4,
}

/// Default log categories for common subsystems
/// Users can define their own categories by implementing the LogCategory trait
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DefaultLogCategory {
    Computation,
    Engine,
    Promise,
    Property,
    Execution,
    Snapshot,
    Registry,
    Concurrency,
    IO,
    Lifecycle,
    Monitoring,
    ErrorHandling,
}

/// Trait for custom log categories
/// Implement this trait to define your own log categories
pub trait LogCategory: Sized {
    /// Get a string representation of the category
    fn as_str(&self) -> &'static str;
    
    /// Create a category from a string (for deserialization)
    fn from_str(s: &str) -> Option<Self>;
}

impl LogCategory for DefaultLogCategory {
    fn as_str(&self) -> &'static str {
        match self {
            DefaultLogCategory::Computation => "Computation",
            DefaultLogCategory::Engine => "Engine",
            DefaultLogCategory::Promise => "Promise",
            DefaultLogCategory::Property => "Property",
            DefaultLogCategory::Execution => "Execution",
            DefaultLogCategory::Snapshot => "Snapshot",
            DefaultLogCategory::Registry => "Registry",
            DefaultLogCategory::Concurrency => "Concurrency",
            DefaultLogCategory::IO => "IO",
            DefaultLogCategory::Lifecycle => "Lifecycle",
            DefaultLogCategory::Monitoring => "Monitoring",
            DefaultLogCategory::ErrorHandling => "ErrorHandling",
        }
    }
    
    fn from_str(s: &str) -> Option<Self> {
        match s {
            "Computation" => Some(DefaultLogCategory::Computation),
            "Engine" => Some(DefaultLogCategory::Engine),
            "Promise" => Some(DefaultLogCategory::Promise),
            "Property" => Some(DefaultLogCategory::Property),
            "Execution" => Some(DefaultLogCategory::Execution),
            "Snapshot" => Some(DefaultLogCategory::Snapshot),
            "Registry" => Some(DefaultLogCategory::Registry),
            "Concurrency" => Some(DefaultLogCategory::Concurrency),
            "IO" => Some(DefaultLogCategory::IO),
            "Lifecycle" => Some(DefaultLogCategory::Lifecycle),
            "Monitoring" => Some(DefaultLogCategory::Monitoring),
            "ErrorHandling" => Some(DefaultLogCategory::ErrorHandling),
            _ => None,
        }
    }
}

/// Configuration for the adaptive logger
#[derive(Debug, Clone)]
pub struct LoggerConfig {
    /// Minimum log level to capture
    pub min_level: LogLevel,
    /// Lower bound threshold for special location logs
    pub low_frequency_threshold: u64,
    /// Upper bound for high frequency logs
    pub high_frequency_threshold: u64,
    /// Maximum bytes per second
    pub max_bytes_per_second: usize,
    /// Maximum bytes per file
    pub max_bytes_per_file: usize,
    /// Base sampling rate (0.0 to 1.0)
    pub base_sampling_rate: f64,
}

impl Default for LoggerConfig {
    fn default() -> Self {
        Self {
            min_level: LogLevel::Debug,
            low_frequency_threshold: 10,
            high_frequency_threshold: 1000,
            max_bytes_per_second: 128 * 1024, // 128KB
            max_bytes_per_file: 512 * 1024,   // 512KB
            base_sampling_rate: 0.1,
        }
    }
}

// Thread-local random number generator for sampling
thread_local! {
    static RNG: Cell<u64> = Cell::new(0);
}

/// Simple fast random number generator
fn fast_random() -> u64 {
    RNG.with(|rng| {
        let mut seed = rng.get();
        if seed == 0 {
            seed = current_timestamp();
        }
        // Simple xorshift64
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        rng.set(seed);
        seed
    })
}

/// Statistics for a specific log location
#[derive(Debug)]
struct LogStats {
    /// Count of log attempts
    count: AtomicU64,
    /// Last time this location was logged
    last_logged: AtomicU64,
    /// Sampling rate for this location
    sampling_rate: RwLock<f64>,
}

impl LogStats {
    fn new() -> Self {
        Self {
            count: AtomicU64::new(0),
            last_logged: AtomicU64::new(0),
            sampling_rate: RwLock::new(0.1),
        }
    }
}

/// Adaptive sampling logger
pub struct AdaptiveLogger<C: LogCategory = DefaultLogCategory> {
    /// Configuration
    config: LoggerConfig,
    /// Statistics for different log locations
    stats: RwLock<HashMap<String, Arc<LogStats>>>,
    /// Global byte counter
    bytes_written: AtomicU64,
    /// Last reset time for rate limiting
    last_reset: AtomicU64,
    /// Current bytes written in this second
    current_second_bytes: AtomicU64,
    /// Log file handle
    log_file: Mutex<File>,
    /// Current file size
    current_file_size: AtomicU64,
    /// Whether logging is enabled
    enabled: AtomicBool,
    /// Phantom data to hold the category type
    _category: std::marker::PhantomData<C>,
}

impl<C: LogCategory> AdaptiveLogger<C> {
    /// Create a new adaptive logger
    pub fn new(config: LoggerConfig) -> Result<Arc<Self>, std::io::Error> {
        let log_file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open("debug_trace.log")?;

        let logger = Arc::new(Self {
            config,
            stats: RwLock::new(HashMap::new()),
            bytes_written: AtomicU64::new(0),
            last_reset: AtomicU64::new(current_timestamp()),
            current_second_bytes: AtomicU64::new(0),
            log_file: Mutex::new(log_file),
            current_file_size: AtomicU64::new(0),
            enabled: AtomicBool::new(true),
            _category: std::marker::PhantomData,
        });

        Ok(logger)
    }

    /// Check if we should log this message based on adaptive sampling
    fn should_log(&self, location: &str, level: LogLevel) -> bool {
        // Check if logging is enabled
        if !self.enabled.load(Ordering::Relaxed) {
            return false;
        }

        // Check minimum level
        if level < self.config.min_level {
            return false;
        }

        // Get or create stats for this location
        let stats = {
            let mut stats_map = self.stats.write().unwrap();
            stats_map.entry(location.to_string())
                .or_insert_with(|| Arc::new(LogStats::new()))
                .clone()
        };

        // Increment count
        let count = stats.count.fetch_add(1, Ordering::Relaxed) + 1;

        // Update sampling rate based on frequency
        let sampling_rate = {
            let mut rate = stats.sampling_rate.write().unwrap();
            
            // Adjust sampling rate based on frequency
            if count < self.config.low_frequency_threshold {
                // For low frequency logs, always log
                *rate = 1.0;
            } else if count > self.config.high_frequency_threshold {
                // For high frequency logs, reduce sampling rate
                *rate = (*rate * 0.9).max(0.001); // Minimum 0.1%
            } else {
                // For medium frequency, adjust gradually
                let target_rate = (self.config.base_sampling_rate * 
                    (self.config.high_frequency_threshold as f64 / count as f64))
                    .min(1.0)
                    .max(0.001);
                *rate = *rate * 0.95 + target_rate * 0.05;
            }
            
            *rate
        };

        // Check rate limiting
        let now = current_timestamp();
        let last_reset = self.last_reset.load(Ordering::Relaxed);
        
        // Reset counters every second
        if now - last_reset >= 1000 {
            self.last_reset.store(now, Ordering::Relaxed);
            self.current_second_bytes.store(0, Ordering::Relaxed);
        }

        // Check if we're exceeding byte rate limit
        let current_bytes = self.current_second_bytes.load(Ordering::Relaxed);
        if current_bytes >= self.config.max_bytes_per_second as u64 {
            return false;
        }

        // Apply sampling
        let should_log = if sampling_rate >= 1.0 {
            true
        } else {
            let rand_val = (fast_random() % 10000) as f64 / 10000.0;
            rand_val < sampling_rate
        };

        if should_log {
            stats.last_logged.store(now, Ordering::Relaxed);
        }

        should_log
    }

    /// Write a log message
    pub fn log(&self, level: LogLevel, category: C, location: &str, message: &str) {
        // Apply sampling to ensure high frequency logs are managed appropriately
        if !self.should_log(location, level) {
            return;
        }

        let timestamp = current_timestamp();
        let log_line = format!("[{}][{:?}][{}] {} - {}\n", 
            timestamp, level, category.as_str(), location, message);
        
        let bytes = log_line.len();
        
        // Update counters
        self.bytes_written.fetch_add(bytes as u64, Ordering::Relaxed);
        self.current_second_bytes.fetch_add(bytes as u64, Ordering::Relaxed);
        let new_file_size = self.current_file_size.fetch_add(bytes as u64, Ordering::Relaxed) + bytes as u64;
        
        // Check if we need to rotate the file
        if new_file_size >= self.config.max_bytes_per_file as u64 {
            self.rotate_file().unwrap_or_else(|e| eprintln!("Failed to rotate log file: {}", e));
        }
        
        // Write to file and flush immediately - critical for stack overflow debugging
        match self.log_file.lock() {
            Ok(mut file) => {
                if let Err(e) = file.write_all(log_line.as_bytes()) {
                    eprintln!("Failed to write to log file: {}", e);
                }
                // Critical: Always flush to ensure logs aren't lost during stack overflow
                if let Err(e) = file.flush() {
                    eprintln!("Failed to flush log file: {}", e);
                }
                // Additional sync to ensure data is written to disk
                if let Err(e) = file.sync_all() {
                    eprintln!("Failed to sync log file: {}", e);
                }
            },
            Err(e) => {
                eprintln!("Failed to acquire log file lock: {}", e);
            }
        }
    }

    /// Rotate the log file
    fn rotate_file(&self) -> Result<(), std::io::Error> {
        let timestamp = current_timestamp();
        let new_filename = format!("debug_trace_{}.log", timestamp);
        
        let new_file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&new_filename)?;
        
        let mut file_lock = self.log_file.lock().unwrap();
        *file_lock = new_file;
        self.current_file_size.store(0, Ordering::Relaxed);
        
        Ok(())
    }

    /// Get current statistics
    pub fn get_stats(&self) -> HashMap<String, u64> {
        let stats_map = self.stats.read().unwrap();
        stats_map.iter()
            .map(|(k, v)| (k.clone(), v.count.load(Ordering::Relaxed)))
            .collect()
    }

    /// Enable or disable logging
    pub fn set_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Ordering::Relaxed);
    }
    
    /// Check if logging is enabled
    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }
}

/// Get current timestamp in milliseconds
fn current_timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::from_secs(0))
        .as_millis() as u64
}

/// Global logger instance with default category
static GLOBAL_LOGGER: Mutex<Option<Arc<AdaptiveLogger<DefaultLogCategory>>>> = Mutex::new(None);

/// Initialize the global logger with default categories
pub fn init_logger(config: LoggerConfig) -> Result<(), std::io::Error> {
    let logger = AdaptiveLogger::new(config)?;
    match GLOBAL_LOGGER.lock() {
        Ok(mut guard) => {
            *guard = Some(logger);
            Ok(())
        }
        Err(_) => {
            // If we can't acquire the lock, the logger might already be initialized
            Ok(())
        }
    }
}

/// Check if logger is already initialized
pub fn is_logger_initialized() -> bool {
    match GLOBAL_LOGGER.lock() {
        Ok(guard) => guard.is_some(),
        Err(_) => false,
    }
}

/// Get the global logger
pub fn get_logger() -> Option<Arc<AdaptiveLogger<DefaultLogCategory>>> {
    match GLOBAL_LOGGER.lock() {
        Ok(guard) => guard.clone(),
        Err(_) => None,
    }
}

/// Log a message with the global logger
pub fn log(level: LogLevel, category: DefaultLogCategory, location: &str, message: &str) {
    if let Some(logger) = get_logger() {
        logger.log(level, category, location, message);
    }
}

/// Convenience macros for different log levels with default categories
#[macro_export]
macro_rules! log_trace {
    ($category:expr, $location:expr, $msg:expr) => {
        $crate::log($crate::LogLevel::Trace, $category, $location, $msg)
    };
    ($category:expr, $location:expr, $fmt:expr, $($arg:tt)*) => {
        $crate::log($crate::LogLevel::Trace, $category, $location, &format!($fmt, $($arg)*))
    };
}

#[macro_export]
macro_rules! log_debug {
    ($category:expr, $location:expr, $msg:expr) => {
        $crate::log($crate::LogLevel::Debug, $category, $location, $msg)
    };
    ($category:expr, $location:expr, $fmt:expr, $($arg:tt)*) => {
        $crate::log($crate::LogLevel::Debug, $category, $location, &format!($fmt, $($arg)*))
    };
}

#[macro_export]
macro_rules! log_info {
    ($category:expr, $location:expr, $msg:expr) => {
        $crate::log($crate::LogLevel::Info, $category, $location, $msg)
    };
    ($category:expr, $location:expr, $fmt:expr, $($arg:tt)*) => {
        $crate::log($crate::LogLevel::Info, $category, $location, &format!($fmt, $($arg)*))
    };
}

#[macro_export]
macro_rules! log_warn {
    ($category:expr, $location:expr, $msg:expr) => {
        $crate::log($crate::LogLevel::Warn, $category, $location, $msg)
    };
    ($category:expr, $location:expr, $fmt:expr, $($arg:tt)*) => {
        $crate::log($crate::LogLevel::Warn, $category, $location, &format!($fmt, $($arg)*))
    };
}

#[macro_export]
macro_rules! log_error {
    ($category:expr, $location:expr, $msg:expr) => {
        $crate::log($crate::LogLevel::Error, $category, $location, $msg)
    };
    ($category:expr, $location:expr, $fmt:expr, $($arg:tt)*) => {
        $crate::log($crate::LogLevel::Error, $category, $location, &format!($fmt, $($arg)*))
    };
}
