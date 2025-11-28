use std::sync::Arc;
use reactive_trio::{ReactiveEngine};
use reactive_dsl_traits::{DSLReactiveProperty, DSLValue};
use async_trait::async_trait;
use tokio::sync::RwLock;

use std::any::Any;

// Define property type enum
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub enum PropertyType {
    Integer,
    Float,
    String,
    Boolean,
    Any,
    List,
    Map,
}

// CommonReactiveProperty implementation for the reactive_python_extension
#[allow(dead_code)]
pub struct CommonReactiveProperty {
    name: String,
    engine: Arc<ReactiveEngine>,
    property_type: PropertyType,
    // We'll store subscribers here to allow for change notifications
    subscribers: Arc<RwLock<Vec<Box<dyn Fn(DSLValue, DSLValue) -> Result<(), anyhow::Error> + Send + Sync>>>>,
}

impl CommonReactiveProperty {
    #[allow(dead_code)]
    pub fn new(name: String, engine: Arc<ReactiveEngine>) -> Self {
        Self { 
            name, 
            engine, 
            property_type: PropertyType::Any,
            subscribers: Arc::new(RwLock::new(Vec::new())),
        }
    }
}

#[async_trait]
impl DSLReactiveProperty for CommonReactiveProperty {
    async fn get_value(&self) -> Result<DSLValue, anyhow::Error> {
        // Try to get the property from the engine with different types
        // First try integer
        if let Ok(int_prop) = self.engine.get_property::<i64>(&self.name) {
            return Ok(DSLValue::Integer(int_prop.get_value()));
        }
        
        // Then try float
        if let Ok(float_prop) = self.engine.get_property::<f64>(&self.name) {
            return Ok(DSLValue::Float(float_prop.get_value()));
        }
        
        // Then try string
        if let Ok(string_prop) = self.engine.get_property::<String>(&self.name) {
            return Ok(DSLValue::String(string_prop.get_value()));
        }
        
        // For other types, we'll return a default null value
        Ok(DSLValue::Null)
    }
    
    async fn set_value(&self, value: DSLValue) -> Result<(), anyhow::Error> {
        // Get the old value to pass to subscribers
        let old_value = self.get_value().await.unwrap_or(DSLValue::Null);
        
        // Set the value in the engine with the appropriate type
        match value.clone() {
            DSLValue::Integer(int_val) => {
                let _prop = self.engine.define_property(&self.name, int_val);
                // The property is set, just need to trigger subscribers
            },
            DSLValue::Float(float_val) => {
                let _prop = self.engine.define_property(&self.name, float_val);
            },
            DSLValue::String(string_val) => {
                let _prop = self.engine.define_property(&self.name, string_val);
            },
            DSLValue::Boolean(bool_val) => {
                let int_val = if bool_val { 1 } else { 0 };
                let _prop = self.engine.define_property(&self.name, int_val);
            },
            DSLValue::Null => {
                let _prop = self.engine.define_property(&self.name, "null".to_string());
            },
            DSLValue::List(_) | DSLValue::Map(_) => {
                // For complex types, convert to string representation
                let string_val = format!("{:?}", value);
                let _prop = self.engine.define_property(&self.name, string_val);
            }
        }
        
        // Notify subscribers of the change
        let subscribers = self.subscribers.read().await;
        for subscriber in subscribers.iter() {
            // Call the subscriber with old and new values
            if let Err(e) = subscriber(old_value.clone(), value.clone()) {
                eprintln!("Error in property subscriber: {}", e);
            }
        }
        
        Ok(())
    }
    
    async fn subscribe(&self, callback: Box<dyn Fn(DSLValue, DSLValue) -> Result<(), anyhow::Error> + Send + Sync>) -> Result<(), anyhow::Error> {
        let mut subscribers = self.subscribers.write().await;
        subscribers.push(callback);
        Ok(())
    }
    
    async fn subscribe_with_context(&self, callback: Box<dyn Fn(DSLValue, DSLValue) -> Result<(), anyhow::Error> + Send + Sync>) -> Result<(), anyhow::Error> {
        // This is the same as subscribe for our implementation
        self.subscribe(callback).await
    }
    
    async fn unsubscribe(&self, callback_id: usize) -> Result<(), anyhow::Error> {
        let mut subscribers = self.subscribers.write().await;
        if callback_id < subscribers.len() {
            let _ = subscribers.remove(callback_id);
            Ok(())
        } else {
            Err(anyhow::anyhow!("Callback ID {} out of bounds", callback_id))
        }
    }
    
    fn name(&self) -> &str {
        &self.name
    }
    
    fn is_reactive(&self) -> bool {
        true
    }
    
    fn as_any(&self) -> &dyn Any {
        self
    }
    
    fn has_subscribers(&self) -> bool {
        // This is a simplified check - in a real implementation you'd check the actual subscriber count
        true
    }
    
    fn subscriber_count(&self) -> usize {
        // This is a simplified count - in a real implementation you'd check the actual subscriber count
        0
    }
    
    fn timestamp(&self) -> std::time::SystemTime {
        std::time::SystemTime::now()
    }
}