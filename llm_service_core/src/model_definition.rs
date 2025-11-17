use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TypeDefinition {
    pub name: String,
    pub generics: Vec<TypeDefinition>,
    pub is_optional: bool,
    pub is_vector: bool,
    pub is_hashmap: bool,
    pub is_primitive: bool,
    pub inner_type: Option<Box<TypeDefinition>>, // For Option, Vec, etc.
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FieldDefinition {
    pub name: String,
    pub type_def: TypeDefinition,
    pub documentation: Option<String>,
    pub attributes: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelDefinition {
    pub name: String,
    pub fields: Vec<FieldDefinition>,
    pub dependencies: HashSet<String>,
    pub documentation: Option<String>,
    pub attributes: Vec<String>,
    pub generics: Vec<String>,
    pub lifetimes: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct GlobalFieldMask {
    pub masks: HashMap<String, bool>,
}

impl GlobalFieldMask {
    pub fn new() -> Self {
        Self {
            masks: HashMap::new(),
        }
    }

    pub fn add_mask(&mut self, field_path: &str, include: bool) {
        self.masks.insert(field_path.to_string(), include);
    }

    pub fn should_include(&self, model_name: &str, field_name: &str) -> bool {
        let full_path = format!("{}.{}", model_name, field_name);
        *self.masks.get(&full_path).unwrap_or(&true)
    }
}

impl Default for GlobalFieldMask {
    fn default() -> Self {
        Self::new()
    }
}

pub trait ModelExtractor {
    fn get_model_definition() -> ModelDefinition;
    fn get_model_dependencies() -> HashSet<String>;
}