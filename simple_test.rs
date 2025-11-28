use reactive_python_extension::{R, R_get, R_set, R_call, R_define, R_execute, RAPI};
use reactive_dsl_traits::DSLValue;
use tokio;

#[tokio::main]
async fn main() -> Result<(), anyhow::Error> {
    println!("Simple Python execution test");
    
    // Basic property setting
    R_set!("test_value", DSLValue::Integer(42))?;
    let value = R_get!("test_value")?;
    println!("Value: {:?}", value);
    
    // Test simple Python execution
    let result = R_call!("print('Hello from Python')");
    println!("Python result: {:?}", result);
    
    // Test Python execution with access to properties
    let result2 = R_call!("print('test_value is:', test_value)");
    println!("Python result2: {:?}", result2);
    
    Ok(())
}