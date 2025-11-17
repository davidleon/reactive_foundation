mod model_definition;
pub use model_definition::{ModelDefinition, ModelExtractor, TypeDefinition, FieldDefinition, GlobalFieldMask};
use async_openai::{
    types::{
        ChatCompletionRequestMessage, CreateChatCompletionRequestArgs, ChatCompletionRequestUserMessageArgs, ChatCompletionRequestSystemMessageArgs,
    },
    Client,
};
use futures::StreamExt;
use std::io::Write;
use async_openai::config::OpenAIConfig;
use serde::de::DeserializeOwned;
use std::time::Duration;
use thiserror::Error;
use adaptive_sampling_logger::{AdaptiveLogger, DefaultLogCategory, LoggerConfig, LogLevel};
use std::sync::Arc;

#[derive(Error, Debug)]
pub enum LLMError {
    #[error("OpenAI API error: {0}")]
    OpenAIError(#[from] async_openai::error::OpenAIError),
    #[error("JSON parsing error: {0}")]
    JsonError(#[from] serde_json::Error),
    #[error("HTTP error: {0}")]
    HttpError(#[from] reqwest::Error),
    #[error("Maximum retries exceeded")]
    MaxRetriesExceeded,
    #[error("Model definition error: {0}")]
    ModelDefinitionError(String),
    #[error("Configuration error: {0}")]
    ConfigError(String),
}

#[derive(Debug, Clone)]
pub struct LLMServiceConfig {
    pub api_key: Option<String>,
    pub endpoint: Option<String>,
    pub model: String,
}

impl Default for LLMServiceConfig {
    fn default() -> Self {
        Self {
            api_key: None,
            endpoint: None,
            model: "gpt-3.5-turbo".to_string(),
        }
    }
}

pub struct LLMService {
    client: Client<OpenAIConfig>,
    max_retries: u32,
    retry_delay: Duration,
    pub model: String,  // Make public for testing
    logger: Arc<AdaptiveLogger<DefaultLogCategory>>,
}

impl LLMService {
    pub fn new(config: LLMServiceConfig) -> Result<Self, LLMError> {
        let mut openai_config = OpenAIConfig::default();
        
        // Use references to avoid moving the values
        if let Some(ref key) = config.api_key {
            openai_config = openai_config.with_api_key(key);
        }
        
        if let Some(ref endpoint) = config.endpoint {
            openai_config = openai_config.with_api_base(endpoint);
        }
        
        // Validate configuration before creating the client
        if config.endpoint.as_ref().map_or(false, |s| s.is_empty()) {
            return Err(LLMError::ConfigError("Endpoint URL cannot be empty".to_string()));
        }
        
        if config.api_key.as_ref().map_or(false, |s| s.is_empty()) {
            return Err(LLMError::ConfigError("API key cannot be empty".to_string()));
        }
        
        if config.model.is_empty() {
            return Err(LLMError::ConfigError("Model name cannot be empty".to_string()));
        }
        
        let client = Client::with_config(openai_config);
        
        // Initialize the adaptive logger
        let logger_config = LoggerConfig::default();
        let logger = AdaptiveLogger::new(logger_config)
            .map_err(|e| LLMError::ConfigError(format!("Failed to create logger: {}", e)))?;
        
        Ok(Self {
            client,
            max_retries: 3,
            retry_delay: Duration::from_secs(1),
            model: config.model,
            logger,
        })
    }
    
    pub fn new_with_api_key(api_key: Option<String>) -> Self {
        let config = LLMServiceConfig {
            api_key,
            endpoint: None,
            model: "gpt-3.5-turbo".to_string(),
        };
        Self::new(config).expect("Failed to create LLM service with default config")
    }

    pub fn with_max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = max_retries;
        self
    }

    pub fn with_retry_delay(mut self, delay: Duration) -> Self {
        self.retry_delay = delay;
        self
    }
    
    pub fn with_model(mut self, model: String) -> Self {
        self.model = model;
        self
    }

    pub async fn extract_struct_with_retry<T: ModelExtractor + DeserializeOwned>(
        &self,
        prompt: &str,
    ) -> Result<T, LLMError> {
        let model_definition = T::get_model_definition();
        let schema = self.format_model_definition(&model_definition);

        self.logger.log(LogLevel::Info, DefaultLogCategory::Execution, "extract_struct_with_retry", &format!("Starting LLM extraction for type: {}", model_definition.name));
        self.logger.log(LogLevel::Debug, DefaultLogCategory::Execution, "extract_struct_with_retry", &format!("Schema: {}", schema));

        let system_message = format!(
            "You are a precise data extraction assistant. Extract information from the user's input according to the provided schema. Respond ONLY with valid JSON that matches the schema exactly. Do not include any additional text, explanations, or markdown formatting.\n\nSchema:\n{}",
            schema
        );

        let mut attempt = 0;
        loop {
            attempt += 1;
            self.logger.log(LogLevel::Info, DefaultLogCategory::Execution, "extract_struct_with_retry", &format!("LLM extraction attempt {} for type: {}", attempt, model_definition.name));
            
            let request = CreateChatCompletionRequestArgs::default()
                .model(&self.model)
                .messages(vec![
                    ChatCompletionRequestMessage::System(
                        ChatCompletionRequestSystemMessageArgs::default()
                            .content(system_message.clone())
                            .build()?
                    ),
                    ChatCompletionRequestMessage::User(
                        ChatCompletionRequestUserMessageArgs::default()
                            .content(prompt)
                            .build()?
                    )
                ])
                .build()?;

            let response = self.client.chat().create(request).await?;
            
            if let Some(choice) = response.choices.first() {
                if let Some(content) = &choice.message.content {
                    match serde_json::from_str::<T>(content) {
                        Ok(result) => {
                            self.logger.log(LogLevel::Info, DefaultLogCategory::Execution, "extract_struct_with_retry", &format!("Successfully extracted {} type from LLM response", model_definition.name));
                            return Ok(result);
                        }
                        Err(e) => {
                            self.logger.log(LogLevel::Warn, DefaultLogCategory::Execution, "extract_struct_with_retry", &format!("Failed to parse LLM response for type {}: {:?}, attempt {}/{}", model_definition.name, e, attempt, self.max_retries));
                            if attempt >= self.max_retries {
                                self.logger.log(LogLevel::Error, DefaultLogCategory::Execution, "extract_struct_with_retry", &format!("Max retries exceeded for type {}: {}", model_definition.name, e));
                                return Err(LLMError::JsonError(e));
                            }
                            // Wait before retrying
                            tokio::time::sleep(self.retry_delay * attempt).await;
                            continue;
                        }
                    }
                }
            }

            self.logger.log(LogLevel::Warn, DefaultLogCategory::Execution, "extract_struct_with_retry", &format!("No content in LLM response for type {}, attempt {}/{}", model_definition.name, attempt, self.max_retries));
            if attempt >= self.max_retries {
                self.logger.log(LogLevel::Error, DefaultLogCategory::Execution, "extract_struct_with_retry", &format!("Max retries exceeded for type {}", model_definition.name));
                return Err(LLMError::MaxRetriesExceeded);
            }
            
            tokio::time::sleep(self.retry_delay * attempt).await;
        }
    }

    /// Extracts a struct with streaming output, allowing real-time output display
    pub async fn extract_struct_with_streaming<T: ModelExtractor + DeserializeOwned + std::fmt::Debug>(
        &self,
        prompt: &str,
    ) -> Result<T, LLMError> {
        let model_definition = T::get_model_definition();
        let schema = self.format_model_definition(&model_definition);

        self.logger.log(LogLevel::Info, DefaultLogCategory::Execution, "extract_struct_with_streaming", &format!("Starting streaming LLM extraction for type: {}", model_definition.name));
        self.logger.log(LogLevel::Debug, DefaultLogCategory::Execution, "extract_struct_with_streaming", &format!("Schema: {}", schema));

        let system_message = format!(
            "You are a precise data extraction assistant. Extract information from the user's input according to the provided schema. Respond ONLY with valid JSON that matches the schema exactly. Do not include any additional text, explanations, or markdown formatting.\n\nSchema:\n{}",
            schema
        );

        let request = CreateChatCompletionRequestArgs::default()
            .model(&self.model)
            .messages(vec![
                ChatCompletionRequestMessage::System(
                    ChatCompletionRequestSystemMessageArgs::default()
                        .content(system_message)
                        .build()?
                ),
                ChatCompletionRequestMessage::User(
                    ChatCompletionRequestUserMessageArgs::default()
                        .content(prompt)
                        .build()?
                )
            ])
            .stream(true) // Enable streaming
            .build()?;

        // Create the stream
        let mut stream = self.client.chat().create_stream(request).await?;
        
        let mut full_response = String::new();
        self.logger.log(LogLevel::Info, DefaultLogCategory::Execution, "extract_struct_with_streaming", "Receiving streaming response...");
        
        // Process the stream
        while let Some(result) = stream.next().await {
            match result {
                Ok(response) => {
                    if let Some(choice) = response.choices.first() {
                        if let Some(delta) = &choice.delta.content {
                            // Print the streaming content to stdout
                            print!("{}", delta);
                            std::io::stdout().flush().unwrap();
                            
                            // Accumulate the response
                            full_response.push_str(delta);
                        }
                    }
                }
                Err(e) => {
                    self.logger.log(LogLevel::Error, DefaultLogCategory::Execution, "extract_struct_with_streaming", &format!("Streaming error: {}", e));
                    return Err(LLMError::OpenAIError(e));
                }
            }
        }
        println!(); // New line after streaming is complete
        
        self.logger.log(LogLevel::Info, DefaultLogCategory::Execution, "extract_struct_with_streaming", &format!("Full streaming response received: {}", full_response));

        // Parse the complete response
        match serde_json::from_str::<T>(&full_response) {
            Ok(result) => {
                self.logger.log(LogLevel::Info, DefaultLogCategory::Execution, "extract_struct_with_streaming", &format!("Successfully parsed streaming response for type: {}", model_definition.name));
                Ok(result)
            }
            Err(e) => {
                self.logger.log(LogLevel::Error, DefaultLogCategory::Execution, "extract_struct_with_streaming", &format!("Failed to parse streaming response: {}", e));
                Err(LLMError::JsonError(e))
            }
        }
    }

    pub fn format_model_definition(&self, definition: &ModelDefinition) -> String {
        let mut schema = format!("Model: {}\n", definition.name);
        
        if let Some(doc) = &definition.documentation {
            schema.push_str(&format!("Description: {}\n", doc));
        }
        
        schema.push_str("Fields:\n");
        for field in &definition.fields {
            schema.push_str(&format!("  - {}: {}\n", field.name, self.format_type(&field.type_def)));
            
            if let Some(doc) = &field.documentation {
                schema.push_str(&format!("    Description: {}\n", doc));
            }
        }
        
        schema
    }

    fn format_type(&self, type_def: &TypeDefinition) -> String {
        if type_def.is_optional {
            if let Some(inner) = &type_def.inner_type {
                return format!("Option<{}>", self.format_type(inner));
            }
        }
        
        if type_def.is_vector {
            if let Some(inner) = &type_def.inner_type {
                return format!("Vec<{}>", self.format_type(inner));
            }
        }
        
        if type_def.is_hashmap {
            return "HashMap<...>".to_string();
        }
        
        if !type_def.generics.is_empty() {
            let generics: Vec<String> = type_def.generics.iter().map(|g| self.format_type(g)).collect();
            return format!("{}<{}>", type_def.name, generics.join(", "));
        }
        
        type_def.name.clone()
    }
}