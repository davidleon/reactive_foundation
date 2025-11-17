# Reactive Trio Throttling System Configuration Guide

## Overview
The Reactive Trio system includes a built-in throttling mechanism designed to prevent resource exhaustion and stack overflow issues when creating large numbers of concurrent tasks. This is particularly important for promise chaining operations where multiple tasks might be spawned rapidly.

## Key Components

### Throttling Configuration Parameters
The system uses four main configuration parameters that control task creation and execution rates:

- **max_tasks_per_second**: Maximum number of tasks that can be created per second
- **max_completions_per_second**: Maximum number of task completions per second  
- **spike_detection_window_ms**: Time window (in milliseconds) used to detect task creation bursts
- **spike_duration_threshold_ms**: Duration (in milliseconds) that throttling remains active after detecting a spike

### Default Configuration
The system ships with a default configuration optimized for most use cases:
```
max_tasks_per_second: 2000
max_completions_per_second: 2000  
spike_detection_window_ms: 200
spike_duration_threshold_ms: 1000
```

This configuration supports up to 20 simultaneously spawned chained promises while maintaining system stability.

## How the System Works

### Spike Detection
The throttling system monitors task creation rates over time windows. When too many tasks are created within a short period, it detects this as a "spike" and temporarily throttles new task creation to prevent resource exhaustion.

### Rate Limiting
The system enforces rate limits on both task creation and completion to ensure the system does not become overwhelmed.

### Throttling Activation
When a spike is detected, throttling is activated for the duration specified by `spike_duration_threshold_ms`. During this period, new task creation requests are denied.

## Configuration Guidelines

### For Higher Concurrency Needs
If you need to support more than 20 chained promises simultaneously:

1. **Increase max_tasks_per_second**: Allow more tasks per second (e.g., 3000 for 30+ chained promises)
2. **Increase spike_detection_window_ms**: Use a larger window to smooth out bursts (e.g., 300ms)
3. **Adjust spike_duration_threshold_ms**: Control how long throttling stays active

### For Resource-Constrained Environments
If running on systems with limited resources:

1. **Decrease max_tasks_per_second**: Lower the task creation rate
2. **Decrease spike_detection_window_ms**: Detect spikes more quickly
3. **Increase spike_duration_threshold_ms**: Keep throttling active longer

## Testing Your Configuration
The system includes a deep promise chain test that can be used to validate your configuration:
- Test with your target number of chained promises
- Monitor system performance and resource usage
- Adjust configuration parameters as needed

## Best Practices

1. **Start Conservative**: Begin with lower values and increase as needed
2. **Monitor Performance**: Watch system resource usage under load
3. **Test Thoroughly**: Validate configuration changes with realistic workloads
4. **Consider Use Cases**: Adjust based on your specific application patterns

The throttling system provides a balance between allowing sufficient concurrency for normal operations while preventing resource exhaustion during bursts of activity.
