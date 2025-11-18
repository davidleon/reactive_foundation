use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use once_cell::sync::Lazy;
use crate::dynamic_value::DynamicValue;
use crate::conversions::{ConversionError, FromDynamicValue};

/// A reactive store that manages reactive properties with automatic dependency tracking
pub struct ReactiveStore {
    properties: Arc<RwLock<HashMap<String, DynamicValue>>>,
}

impl Default for ReactiveStore {
    fn default() -> Self {
        Self::new()
    }
}

impl ReactiveStore {
    /// Create a new reactive store
    pub fn new() -> Self {
        ReactiveStore {
            properties: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Get a property by name
    pub fn get(&self, name: &str) -> Result<DynamicValue, ConversionError> {
        let properties = self.properties.read().unwrap();
        match properties.get(name) {
            Some(value) => Ok(value.clone()),
            None => Err(ConversionError::TypeMismatch {
                expected: crate::dynamic_value::ValueType::Null,
                actual: crate::dynamic_value::ValueType::Null,
            }),
        }
    }

    /// Get a property by name and attempt to convert it to a specific type
    pub fn get_as<T>(&self, name: &str) -> Result<T, ConversionError>
    where
        T: FromDynamicValue,
    {
        let properties = self.properties.read().unwrap();
        match properties.get(name) {
            Some(value) => T::from_dynamic_value(value),
            None => Err(ConversionError::TypeMismatch {
                expected: crate::dynamic_value::ValueType::Null,
                actual: crate::dynamic_value::ValueType::Null,
            }),
        }
    }

    /// Set a property value by name
    pub fn set(&self, name: String, value: DynamicValue) -> Result<(), ConversionError> {
        let mut properties = self.properties.write().unwrap();
        properties.insert(name, value);
        Ok(())
    }

    /// Create a new property with an initial value
    pub fn create(&self, name: String, initial_value: DynamicValue) -> Result<(), ConversionError> {
        let mut properties = self.properties.write().unwrap();
        if properties.contains_key(&name) {
            return Err(ConversionError::TypeMismatch {
                expected: crate::dynamic_value::ValueType::Null,
                actual: crate::dynamic_value::ValueType::Null,
            });
        }
        properties.insert(name, initial_value);
        Ok(())
    }

    /// Check if a property exists
    pub fn has(&self, name: &str) -> bool {
        let properties = self.properties.read().unwrap();
        properties.contains_key(name)
    }

    /// Remove a property
    pub fn remove(&self, name: &str) -> Option<DynamicValue> {
        let mut properties = self.properties.write().unwrap();
        properties.remove(name)
    }

    /// Get a clone of all property names
    pub fn property_names(&self) -> Vec<String> {
        let properties = self.properties.read().unwrap();
        properties.keys().cloned().collect()
    }

    /// Get the number of properties
    pub fn len(&self) -> usize {
        let properties = self.properties.read().unwrap();
        properties.len()
    }

    /// Check if the store is empty
    pub fn is_empty(&self) -> bool {
        let properties = self.properties.read().unwrap();
        properties.is_empty()
    }
}

/// Global reactive store instance for convenience
pub struct R;

impl R {
    /// Static instance of the reactive store
    pub fn instance() -> &'static ReactiveStore {
        static REACTIVE_STORE: Lazy<ReactiveStore> = Lazy::new(ReactiveStore::new);
        &REACTIVE_STORE
    }

    /// Get a property by name
    pub fn get(name: &str) -> Result<DynamicValue, ConversionError> {
        Self::instance().get(name)
    }

    /// Get a property by name and attempt to convert it to a specific type
    pub fn get_as<T>(name: &str) -> Result<T, ConversionError>
    where
        T: FromDynamicValue,
    {
        Self::instance().get_as(name)
    }

    /// Set a property value by name
    pub fn set(name: String, value: DynamicValue) -> Result<(), ConversionError> {
        Self::instance().set(name, value)
    }

    /// Create a new property with an initial value
    pub fn create(name: String, initial_value: DynamicValue) -> Result<(), ConversionError> {
        Self::instance().create(name, initial_value)
    }
}