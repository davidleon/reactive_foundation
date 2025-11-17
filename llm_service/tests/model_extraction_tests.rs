use llm_service::ModelExtractor;  // This provides the derive macro
use llm_service_core::ModelExtractor as _;  // This provides the trait (imported for derive to work)
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

// Test struct to extract type definitions
#[derive(Debug, Clone, Serialize, Deserialize, ModelExtractor)]
pub struct Person {
    /// The person's name
    pub name: String,
    /// The person's age
    pub age: u32,
    /// The person's email
    pub email: String,
    /// The person's address
    pub address: Option<String>,
    /// The person's phone numbers
    pub phone_numbers: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ModelExtractor)]
pub struct Company {
    /// The company's name
    pub name: String,
    /// The company's employees
    pub employees: Vec<Person>,
    /// The company's address
    pub address: String,
    /// The company's metadata
    pub metadata: HashMap<String, String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_model_extraction() {
        let person_def = Person::get_model_definition();
        assert_eq!(person_def.name, "Person");
        assert_eq!(person_def.fields.len(), 5);
        assert!(person_def.fields.iter().any(|f| f.name == "name"));
        assert!(person_def.fields.iter().any(|f| f.name == "age"));
        assert!(person_def.fields.iter().any(|f| f.name == "email"));
        assert!(person_def.fields.iter().any(|f| f.name == "address"));
        assert!(person_def.fields.iter().any(|f| f.name == "phone_numbers"));
        
        // Check that address field is optional
        let address_field = person_def.fields.iter().find(|f| f.name == "address").unwrap();
        assert!(address_field.type_def.is_optional);
        
        // Check that phone_numbers field is a vector
        let phone_field = person_def.fields.iter().find(|f| f.name == "phone_numbers").unwrap();
        assert!(phone_field.type_def.is_vector);
        
        println!("Person definition: {:#?}", person_def);
    }

    #[test]
    fn test_company_model_extraction() {
        let company_def = Company::get_model_definition();
        assert_eq!(company_def.name, "Company");
        assert_eq!(company_def.fields.len(), 4);
        
        // Check that employees field is a vector of Person
        let employees_field = company_def.fields.iter().find(|f| f.name == "employees").unwrap();
        assert!(employees_field.type_def.is_vector);
        
        println!("Company definition: {:#?}", company_def);
    }

    #[test]
    fn test_format_model_definition() {
        let company_def = Company::get_model_definition();
        
        // Check that the name field is correctly identified as String
        let name_field = company_def.fields.iter().find(|f| f.name == "name").unwrap();
        assert_eq!(name_field.type_def.name, "String");
        assert_eq!(name_field.type_def.is_primitive, true);
        
        // Check that employees field is correctly identified as Vec<Person>
        let employees_field = company_def.fields.iter().find(|f| f.name == "employees").unwrap();
        assert!(employees_field.type_def.is_vector);
        assert_eq!(employees_field.type_def.name, "Vec");
        
        println!("Company model definition: {:#?}", company_def);
    }
}