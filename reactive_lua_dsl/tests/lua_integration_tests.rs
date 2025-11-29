//! Comprehensive Lua DSL integration tests
//! Tests the full RAPI (Reactive API) implementation

use reactive_dsl_traits::{DSLRuntime, DSLValue};
use reactive_lua_dsl::LuaReactiveRuntime;
use reactive_trio::ReactiveEngine;
use std::sync::Arc;
use std::time::Duration;

// ==========================================
// Property Management Tests
// ==========================================

#[tokio::test]
async fn test_define_property_integer() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    let prop = runtime
        .define_property("my_int", DSLValue::Integer(42))
        .await
        .unwrap();

    let value = prop.get_value().await.unwrap();
    assert_eq!(value, DSLValue::Integer(42));
}

#[tokio::test]
async fn test_define_property_float() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    let prop = runtime
        .define_property("my_float", DSLValue::Float(3.14159))
        .await
        .unwrap();

    let value = prop.get_value().await.unwrap();
    if let DSLValue::Float(f) = value {
        assert!((f - 3.14159).abs() < 0.0001);
    } else {
        panic!("Expected Float, got {:?}", value);
    }
}

#[tokio::test]
async fn test_define_property_string() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    let prop = runtime
        .define_property("my_string", DSLValue::String("hello".to_string()))
        .await
        .unwrap();

    let value = prop.get_value().await.unwrap();
    assert_eq!(value, DSLValue::String("hello".to_string()));
}

#[tokio::test]
async fn test_define_property_boolean() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    let prop = runtime
        .define_property("my_bool", DSLValue::Boolean(true))
        .await
        .unwrap();

    let value = prop.get_value().await.unwrap();
    assert_eq!(value, DSLValue::Boolean(true));
}

#[tokio::test]
async fn test_get_property() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    // Define property
    runtime
        .define_property("test_prop", DSLValue::Integer(100))
        .await
        .unwrap();

    // Get property by name
    let prop = runtime.get_property("test_prop").await.unwrap();
    let value = prop.get_value().await.unwrap();
    assert_eq!(value, DSLValue::Integer(100));
}

#[tokio::test]
async fn test_property_set_value() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    let prop = runtime
        .define_property("mutable_prop", DSLValue::Integer(10))
        .await
        .unwrap();

    // Change value
    prop.set_value(DSLValue::Integer(20)).await.unwrap();

    let value = prop.get_value().await.unwrap();
    assert_eq!(value, DSLValue::Integer(20));
}

#[tokio::test]
async fn test_property_not_found() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    let result = runtime.get_property("nonexistent").await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_get_all_properties() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_property("prop1", DSLValue::Integer(1))
        .await
        .unwrap();
    runtime
        .define_property("prop2", DSLValue::Integer(2))
        .await
        .unwrap();
    runtime
        .define_property("prop3", DSLValue::Integer(3))
        .await
        .unwrap();

    let all_props = runtime.get_all_properties().await.unwrap();
    assert_eq!(all_props.len(), 3);
    assert!(all_props.contains_key("prop1"));
    assert!(all_props.contains_key("prop2"));
    assert!(all_props.contains_key("prop3"));
}

// ==========================================
// Reactive Property Tests
// ==========================================

#[tokio::test]
async fn test_define_reactive_property() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    let prop = runtime
        .define_reactive_property("reactive_counter", DSLValue::Integer(0))
        .await
        .unwrap();

    assert!(prop.is_reactive());
    assert_eq!(prop.name(), "reactive_counter");
}

#[tokio::test]
async fn test_property_subscriber() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    let prop = runtime
        .define_reactive_property("observed_prop", DSLValue::Integer(0))
        .await
        .unwrap();

    // Subscribe to changes
    let callback =
        Box::new(|_old: DSLValue, _new: DSLValue| -> Result<(), anyhow::Error> { Ok(()) });
    prop.subscribe(callback).await.unwrap();

    assert!(prop.has_subscribers());
    assert_eq!(prop.subscriber_count(), 1);
}

#[tokio::test]
async fn test_property_timestamp() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    let prop = runtime
        .define_reactive_property("timestamped_prop", DSLValue::Integer(0))
        .await
        .unwrap();

    let ts1 = prop.timestamp();

    // Wait a bit and update
    tokio::time::sleep(Duration::from_millis(10)).await;
    prop.set_value(DSLValue::Integer(1)).await.unwrap();

    let ts2 = prop.timestamp();
    assert!(ts2 >= ts1);
}

// ==========================================
// Computation Management Tests
// ==========================================

#[tokio::test]
async fn test_define_computation() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    let comp = runtime
        .define_computation("simple_comp", "return 42", vec![])
        .await
        .unwrap();

    assert_eq!(comp.name(), "simple_comp");
    assert!(!comp.is_reactive()); // No dependencies
}

#[tokio::test]
async fn test_computation_with_dependencies() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_property("x", DSLValue::Integer(10))
        .await
        .unwrap();
    runtime
        .define_property("y", DSLValue::Integer(20))
        .await
        .unwrap();

    let comp = runtime
        .define_computation(
            "sum",
            "return x + y",
            vec!["x".to_string(), "y".to_string()],
        )
        .await
        .unwrap();

    assert!(comp.is_reactive());
    assert_eq!(comp.dependencies().len(), 2);

    let result = comp.execute().await.unwrap();
    assert_eq!(result, DSLValue::Integer(30));
}

#[tokio::test]
async fn test_computation_execute() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    let comp = runtime
        .define_computation("mult", "return 6 * 7", vec![])
        .await
        .unwrap();

    let result = comp.execute().await.unwrap();
    assert_eq!(result, DSLValue::Integer(42));
}

#[tokio::test]
async fn test_get_computation() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_computation("my_comp", "return 1", vec![])
        .await
        .unwrap();

    let comp = runtime.get_computation("my_comp").await.unwrap();
    assert_eq!(comp.name(), "my_comp");
}

#[tokio::test]
async fn test_computation_not_found() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    let result = runtime.get_computation("nonexistent").await;
    assert!(result.is_err());
}

#[tokio::test]
async fn test_get_all_computations() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_computation("comp1", "return 1", vec![])
        .await
        .unwrap();
    runtime
        .define_computation("comp2", "return 2", vec![])
        .await
        .unwrap();

    let all_comps = runtime.get_all_computations().await.unwrap();
    assert_eq!(all_comps.len(), 2);
}

// ==========================================
// Dirty Tracking Tests
// ==========================================

#[tokio::test]
async fn test_computation_dirty_initial_state() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_computation("dirty_comp", "return 1", vec![])
        .await
        .unwrap();

    // Computations should start as dirty
    assert!(runtime.is_computation_dirty("dirty_comp"));
}

#[tokio::test]
async fn test_computation_dirty_after_execute() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_computation("executed_comp", "return 1", vec![])
        .await
        .unwrap();

    let comp = runtime.get_computation("executed_comp").await.unwrap();
    let _ = comp.execute().await;

    // Should not be dirty after execution
    assert!(!runtime.is_computation_dirty("executed_comp"));
}

#[tokio::test]
async fn test_mark_computation_dirty() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_computation("mark_dirty_comp", "return 1", vec![])
        .await
        .unwrap();

    let comp = runtime.get_computation("mark_dirty_comp").await.unwrap();
    let _ = comp.execute().await;

    // Not dirty after execution
    assert!(!runtime.is_computation_dirty("mark_dirty_comp"));

    // Mark dirty
    runtime
        .mark_computation_dirty("mark_dirty_comp")
        .await
        .unwrap();

    // Should be dirty now
    assert!(runtime.is_computation_dirty("mark_dirty_comp"));
}

// ==========================================
// Execution Stats Tests
// ==========================================

#[tokio::test]
async fn test_execution_stats_count() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_computation("stats_comp", "return 1", vec![])
        .await
        .unwrap();

    let comp = runtime.get_computation("stats_comp").await.unwrap();

    // Execute multiple times
    for _ in 0..5 {
        let _ = comp.execute().await;
    }

    let stats = comp.execution_stats();
    assert_eq!(stats.execution_count, 5);
}

#[tokio::test]
async fn test_execution_stats_time() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_computation("time_comp", "return 1", vec![])
        .await
        .unwrap();

    let comp = runtime.get_computation("time_comp").await.unwrap();
    let _ = comp.execute().await;

    let stats = comp.execution_stats();
    assert!(stats.last_execution_time.is_some());
    assert!(stats.average_execution_time.is_some());
}

#[tokio::test]
async fn test_get_execution_stats_via_runtime() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_computation("runtime_stats_comp", "return 1", vec![])
        .await
        .unwrap();

    let comp = runtime.get_computation("runtime_stats_comp").await.unwrap();
    let _ = comp.execute().await;

    let stats = runtime
        .get_execution_stats("runtime_stats_comp")
        .await
        .unwrap();
    assert_eq!(stats.execution_count, 1);
}

// ==========================================
// Computation Result Tests
// ==========================================

#[tokio::test]
async fn test_get_computation_result() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_computation("result_comp", "return 99", vec![])
        .await
        .unwrap();

    let comp = runtime.get_computation("result_comp").await.unwrap();
    let _ = comp.execute().await;

    let result = comp.get_result().unwrap();
    assert_eq!(result, DSLValue::Integer(99));
}

#[tokio::test]
async fn test_get_computation_result_via_runtime() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_computation("runtime_result_comp", "return 88", vec![])
        .await
        .unwrap();

    let comp = runtime
        .get_computation("runtime_result_comp")
        .await
        .unwrap();
    let _ = comp.execute().await;

    let result = runtime
        .get_computation_result("runtime_result_comp")
        .await
        .unwrap();
    assert_eq!(result, DSLValue::Integer(88));
}

// ==========================================
// Error Handling Tests
// ==========================================

#[tokio::test]
async fn test_computation_error_propagation() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    // Create computation with actual syntax error (Lua doesn't error on undefined vars - they're nil)
    runtime
        .define_computation("error_comp", "return 1 +", vec![])
        .await
        .unwrap();

    let comp = runtime.get_computation("error_comp").await.unwrap();
    let result = comp.execute().await;

    // Should return error
    assert!(result.is_err());

    // Check exception is recorded
    let exception = comp.get_exception().unwrap();
    assert!(exception.is_some());
}

#[tokio::test]
async fn test_error_propagation_setting() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_computation("propagation_comp", "return 1", vec![])
        .await
        .unwrap();

    let comp = runtime.get_computation("propagation_comp").await.unwrap();

    // Default should propagate errors
    assert!(comp.should_propagate_error());

    // Disable propagation
    comp.set_error_propagation(false);
    assert!(!comp.should_propagate_error());
}

#[tokio::test]
async fn test_fallback_value() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    // Use actual syntax error (incomplete expression)
    runtime
        .define_computation("fallback_comp", "return 1 +", vec![])
        .await
        .unwrap();

    let comp = runtime.get_computation("fallback_comp").await.unwrap();

    // Set fallback value
    comp.set_fallback_value(Some(DSLValue::Integer(-1)));
    assert_eq!(comp.get_fallback_value(), Some(DSLValue::Integer(-1)));

    // Disable error propagation
    comp.set_error_propagation(false);

    // Execute with error - should return fallback
    let result = comp.execute().await.unwrap();
    assert_eq!(result, DSLValue::Integer(-1));
}

// ==========================================
// Throttle and Debounce Tests
// ==========================================

#[tokio::test]
async fn test_throttled_computation() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_property("counter", DSLValue::Integer(0))
        .await
        .unwrap();

    let comp = runtime
        .define_throttled_computation(
            "throttled_comp",
            "return counter + 1",
            vec!["counter".to_string()],
            Duration::from_millis(100),
        )
        .await
        .unwrap();

    // First execution should work
    let result1 = comp.execute().await.unwrap();
    assert_eq!(result1, DSLValue::Integer(1));

    // Update counter
    let counter_prop = runtime.get_property("counter").await.unwrap();
    counter_prop.set_value(DSLValue::Integer(10)).await.unwrap();

    // Immediate second execution should return cached result due to throttle
    let result2 = comp.execute().await.unwrap();
    assert_eq!(result2, DSLValue::Integer(1)); // Still returns cached value

    // Wait for throttle to expire
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Now execution should work again
    let result3 = comp.execute().await.unwrap();
    assert_eq!(result3, DSLValue::Integer(11));
}

#[tokio::test]
async fn test_debounced_computation() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    let comp = runtime
        .define_debounced_computation(
            "debounced_comp",
            "return 42",
            vec![],
            Duration::from_millis(50),
        )
        .await
        .unwrap();

    // Execution should work
    let result = comp.execute().await.unwrap();
    assert_eq!(result, DSLValue::Integer(42));
}

// ==========================================
// Cancel Computation Tests
// ==========================================

#[tokio::test]
async fn test_cancel_computation() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_computation("cancel_comp", "return 1", vec![])
        .await
        .unwrap();

    let comp = runtime.get_computation("cancel_comp").await.unwrap();

    // Mark dirty
    comp.mark_dirty().await.unwrap();
    assert!(comp.is_dirty());

    // Cancel should clear dirty flag
    runtime.cancel_computation("cancel_comp").await.unwrap();
    assert!(!comp.is_dirty());
}

// ==========================================
// Hang Detection Tests
// ==========================================

#[tokio::test]
async fn test_set_hang_timeout() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_computation("hang_comp", "return 1", vec![])
        .await
        .unwrap();

    // Should not error
    runtime
        .set_hang_timeout("hang_comp", Duration::from_secs(30))
        .await
        .unwrap();
}

#[tokio::test]
async fn test_check_hang() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_computation("check_hang_comp", "return 1", vec![])
        .await
        .unwrap();

    // Should return false for normal computation
    let is_hanging = runtime.check_hang("check_hang_comp").await.unwrap();
    assert!(!is_hanging);
}

// ==========================================
// Dependency Lifecycle Tests
// ==========================================

#[tokio::test]
async fn test_get_computation_dependencies() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_property("dep1", DSLValue::Integer(1))
        .await
        .unwrap();
    runtime
        .define_property("dep2", DSLValue::Integer(2))
        .await
        .unwrap();

    runtime
        .define_computation(
            "deps_comp",
            "return dep1 + dep2",
            vec!["dep1".to_string(), "dep2".to_string()],
        )
        .await
        .unwrap();

    let deps = runtime
        .get_computation_dependencies("deps_comp")
        .await
        .unwrap();
    assert_eq!(deps.len(), 2);
    assert!(deps.contains(&"dep1".to_string()));
    assert!(deps.contains(&"dep2".to_string()));
}

#[tokio::test]
async fn test_get_property_dependents() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_property("shared_prop", DSLValue::Integer(1))
        .await
        .unwrap();

    runtime
        .define_computation(
            "dependent_comp1",
            "return shared_prop + 1",
            vec!["shared_prop".to_string()],
        )
        .await
        .unwrap();

    runtime
        .define_computation(
            "dependent_comp2",
            "return shared_prop * 2",
            vec!["shared_prop".to_string()],
        )
        .await
        .unwrap();

    let dependents = runtime
        .get_property_dependents("shared_prop")
        .await
        .unwrap();
    assert_eq!(dependents.len(), 2);
    assert!(dependents.contains(&"dependent_comp1".to_string()));
    assert!(dependents.contains(&"dependent_comp2".to_string()));
}

#[tokio::test]
async fn test_swap_dependencies() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_property("old_prop", DSLValue::Integer(1))
        .await
        .unwrap();
    runtime
        .define_property("new_prop", DSLValue::Integer(2))
        .await
        .unwrap();

    // Should not error
    runtime
        .swap_dependencies("old_prop", "new_prop")
        .await
        .unwrap();
}

#[tokio::test]
async fn test_rebind_computation() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_property("a", DSLValue::Integer(1))
        .await
        .unwrap();
    runtime
        .define_property("b", DSLValue::Integer(2))
        .await
        .unwrap();
    runtime
        .define_property("c", DSLValue::Integer(3))
        .await
        .unwrap();

    runtime
        .define_computation("rebind_comp", "return a", vec!["a".to_string()])
        .await
        .unwrap();

    // Should not error
    runtime
        .rebind_computation("rebind_comp", &["b".to_string(), "c".to_string()])
        .await
        .unwrap();
}

// ==========================================
// Batch Operations Tests
// ==========================================

#[tokio::test]
async fn test_batch_update() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_property("batch_prop1", DSLValue::Integer(0))
        .await
        .unwrap();
    runtime
        .define_property("batch_prop2", DSLValue::Integer(0))
        .await
        .unwrap();

    let result = runtime
        .batch_update(|| {
            // Batch operations would happen here
            "batch_completed"
        })
        .await;

    assert_eq!(result, "batch_completed");
}

// ==========================================
// Execute Code Tests
// ==========================================

#[tokio::test]
async fn test_execute_code_expression() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    let result = runtime.execute_code("return 5 + 3").await.unwrap();
    assert_eq!(result, DSLValue::Integer(8));
}

#[tokio::test]
async fn test_execute_code_with_properties() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_property("code_prop", DSLValue::Integer(10))
        .await
        .unwrap();

    let result = runtime.execute_code("return code_prop * 2").await.unwrap();
    assert_eq!(result, DSLValue::Integer(20));
}

#[tokio::test]
async fn test_execute_code_statement() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    // In Lua, statements don't return values directly, use return for expressions
    let result = runtime.execute_code("return 'hello world'").await.unwrap();
    assert_eq!(result, DSLValue::String("hello world".to_string()));
}

#[tokio::test]
async fn test_execute_code_string_operations() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    let result = runtime
        .execute_code("return 'hello' .. ' ' .. 'world'")
        .await
        .unwrap();
    assert_eq!(result, DSLValue::String("hello world".to_string()));
}

#[tokio::test]
async fn test_evaluate_expression() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    let result = runtime.evaluate_expression("return 10 / 2").await.unwrap();
    assert_eq!(result, DSLValue::Float(5.0));
}

// ==========================================
// Infrastructure Loading Tests
// ==========================================

#[tokio::test]
async fn test_load_reactive_infrastructure() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    let infra_code = r#"
function double(x)
    return x * 2
end
"#;

    runtime
        .load_reactive_infrastructure(infra_code)
        .await
        .unwrap();

    // Now use the infrastructure function
    let result = runtime.execute_code("return double(21)").await.unwrap();
    assert_eq!(result, DSLValue::Integer(42));
}

// ==========================================
// Execute Reactive Computation Tests
// ==========================================

#[tokio::test]
async fn test_execute_reactive_computation() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_property("factor", DSLValue::Integer(5))
        .await
        .unwrap();

    runtime
        .define_computation(
            "multiplier",
            "return factor * 10",
            vec!["factor".to_string()],
        )
        .await
        .unwrap();

    let result = runtime
        .execute_reactive_computation("multiplier")
        .await
        .unwrap();
    assert_eq!(result, DSLValue::Integer(50));
}

// ==========================================
// Get Reactive Properties Tests
// ==========================================

#[tokio::test]
async fn test_get_reactive_properties() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_reactive_property("reactive1", DSLValue::Integer(1))
        .await
        .unwrap();
    runtime
        .define_reactive_property("reactive2", DSLValue::Integer(2))
        .await
        .unwrap();

    let reactive_props = runtime.get_reactive_properties().await;
    assert_eq!(reactive_props.len(), 2);
    assert!(reactive_props.contains_key("reactive1"));
    assert!(reactive_props.contains_key("reactive2"));
}

// ==========================================
// Complex Scenario Tests
// ==========================================

#[tokio::test]
async fn test_reactive_chain() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    // Define base property
    runtime
        .define_property("base", DSLValue::Integer(10))
        .await
        .unwrap();

    // Define computation depending on base
    runtime
        .define_computation("doubled", "return base * 2", vec!["base".to_string()])
        .await
        .unwrap();

    // Execute doubled
    let comp1 = runtime.get_computation("doubled").await.unwrap();
    let result1 = comp1.execute().await.unwrap();
    assert_eq!(result1, DSLValue::Integer(20));

    // Update base
    let base_prop = runtime.get_property("base").await.unwrap();
    base_prop.set_value(DSLValue::Integer(25)).await.unwrap();

    // Mark computation dirty and re-execute
    runtime.mark_computation_dirty("doubled").await.unwrap();
    let result2 = comp1.execute().await.unwrap();
    assert_eq!(result2, DSLValue::Integer(50));
}

#[tokio::test]
async fn test_conditional_computation() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_property("temperature", DSLValue::Float(25.0))
        .await
        .unwrap();

    // Use a function that returns the result directly
    runtime
        .define_computation(
            "status",
            r#"
            local status
            if temperature > 30 then
                status = "hot"
            elseif temperature < 10 then
                status = "cold"
            else
                status = "comfortable"
            end
            return status
            "#,
            vec!["temperature".to_string()],
        )
        .await
        .unwrap();

    let comp = runtime.get_computation("status").await.unwrap();
    let result = comp.execute().await.unwrap();
    assert_eq!(result, DSLValue::String("comfortable".to_string()));

    // Change temperature
    let temp_prop = runtime.get_property("temperature").await.unwrap();
    temp_prop.set_value(DSLValue::Float(35.0)).await.unwrap();

    let result2 = comp.execute().await.unwrap();
    assert_eq!(result2, DSLValue::String("hot".to_string()));
}

#[tokio::test]
async fn test_cross_dsl_data_sharing() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine.clone());

    // Define property in Lua runtime
    runtime
        .define_property("shared_value", DSLValue::Integer(42))
        .await
        .unwrap();

    // The value should be accessible from the engine
    let prop = engine.get_property::<i64>("shared_value").unwrap();
    assert_eq!(prop.get_value(), 42);

    // Define computation that stores result in engine
    runtime
        .define_computation(
            "computed_value",
            "return shared_value * 2",
            vec!["shared_value".to_string()],
        )
        .await
        .unwrap();

    let comp = runtime.get_computation("computed_value").await.unwrap();
    let _ = comp.execute().await.unwrap();

    // Result should be stored in engine
    let result_prop = engine.get_property::<i64>("computed_value").unwrap();
    assert_eq!(result_prop.get_value(), 84);
}

#[tokio::test]
async fn test_multiple_subscribers() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    let prop = runtime
        .define_reactive_property("multi_sub_prop", DSLValue::Integer(0))
        .await
        .unwrap();

    // Add multiple subscribers
    for _ in 0..3 {
        let callback =
            Box::new(|_old: DSLValue, _new: DSLValue| -> Result<(), anyhow::Error> { Ok(()) });
        prop.subscribe(callback).await.unwrap();
    }

    assert_eq!(prop.subscriber_count(), 3);
}

#[tokio::test]
async fn test_computation_running_state() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    runtime
        .define_computation("running_test", "return 1", vec![])
        .await
        .unwrap();

    let comp = runtime.get_computation("running_test").await.unwrap();

    // Before execution, should not be running
    assert!(!comp.is_running());

    // Execute - after completion should not be running
    let _ = comp.execute().await;
    assert!(!comp.is_running());
}

#[tokio::test]
async fn test_error_consecutive_count() {
    let engine = Arc::new(ReactiveEngine::new());
    let runtime = LuaReactiveRuntime::new(engine);

    // Use actual syntax error (Lua doesn't error on undefined vars)
    runtime
        .define_computation("error_count_test", "return 1 +", vec![])
        .await
        .unwrap();

    let comp = runtime.get_computation("error_count_test").await.unwrap();

    // Execute multiple times with errors
    for _ in 0..3 {
        let _ = comp.execute().await;
    }

    let stats = comp.execution_stats();
    assert!(stats.consecutive_error_count > 0);
    assert!(stats.last_error.is_some());
}
