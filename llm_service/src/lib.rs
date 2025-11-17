use proc_macro::TokenStream;
use quote::quote;
use syn::{
    parse_macro_input, DeriveInput, Data, Fields, Field, Type, GenericArgument, 
    Attribute, punctuated::Punctuated, token::Comma
};
use std::collections::HashSet;

#[proc_macro_derive(ModelExtractor, attributes(model))]
pub fn derive_model_extractor(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    
    let model_definition = generate_model_definition(&input);
    let impl_block = generate_impl_block(&input, &model_definition);
    
    TokenStream::from(impl_block)
}

fn generate_model_definition(input: &DeriveInput) -> proc_macro2::TokenStream {
    let name = &input.ident;
    
    // Extract generics and lifetimes
    let generics = extract_generics(&input.generics);
    let lifetimes = extract_lifetimes(&input.generics);
    
    // Extract attributes
    let attributes = extract_attributes(&input.attrs);
    
    // Extract documentation
    let documentation = match extract_documentation(&input.attrs) {
        Some(docs) => quote! { Some(#docs.to_string()) },
        None => quote! { None },
    };
    
    // Extract fields and their types
    let (fields, dependencies) = extract_fields(&input.data);
    
    quote! {
        ::llm_service_core::ModelDefinition {
            name: stringify!(#name).to_string(),
            fields: #fields,
            dependencies: #dependencies,
            documentation: #documentation,
            attributes: vec![#(#attributes),*],
            generics: vec![#(#generics),*],
            lifetimes: vec![#(#lifetimes),*],
        }
    }
}

fn extract_generics(generics: &syn::Generics) -> Vec<String> {
    generics
        .params
        .iter()
        .filter_map(|param| {
            if let syn::GenericParam::Type(type_param) = param {
                Some(type_param.ident.to_string())
            } else {
                None
            }
        })
        .collect()
}

fn extract_lifetimes(generics: &syn::Generics) -> Vec<String> {
    generics
        .params
        .iter()
        .filter_map(|param| {
            if let syn::GenericParam::Lifetime(lifetime) = param {
                Some(lifetime.lifetime.ident.to_string())
            } else {
                None
            }
        })
        .collect()
}

fn extract_attributes(attrs: &[Attribute]) -> Vec<String> {
    attrs
        .iter()
        .filter_map(|attr| {
            if attr.path().is_ident("model") {
                if let syn::Meta::NameValue(meta) = &attr.meta {
                    if let syn::Expr::Lit(expr_lit) = &meta.value {
                        if let syn::Lit::Str(lit) = &expr_lit.lit {
                            return Some(lit.value());
                        }
                    }
                }
            }
            None
        })
        .collect()
}

fn extract_documentation(attrs: &[Attribute]) -> Option<String> {
    let mut doc_parts = Vec::new();
    
    for attr in attrs {
        if attr.path().is_ident("doc") {
            if let syn::Meta::NameValue(meta) = &attr.meta {
                if let syn::Expr::Lit(expr_lit) = &meta.value {
                    if let syn::Lit::Str(lit) = &expr_lit.lit {
                        let doc_string = lit.value().trim().to_string();
                        if !doc_string.is_empty() {
                            doc_parts.push(doc_string);
                        }
                    }
                }
            }
        }
    }
    
    if doc_parts.is_empty() {
        None
    } else {
        Some(doc_parts.join(" "))
    }
}

fn extract_fields(data: &Data) -> (proc_macro2::TokenStream, proc_macro2::TokenStream) {
    match data {
        Data::Struct(data_struct) => {
            if let Fields::Named(fields_named) = &data_struct.fields {
                let field_defs = fields_named.named.iter().map(|field| {
                    let field_name = field.ident.as_ref().unwrap();
                    let field_name_str = field_name.to_string();
                    let type_def = extract_type_definition(&field.ty);
                    let field_docs = match extract_documentation(&field.attrs) {
                        Some(docs) => quote! { Some(#docs.to_string()) },
                        None => quote! { None },
                    };
                    let field_attrs = extract_field_attributes(&field.attrs);
                    
                    quote! {
                        ::llm_service_core::FieldDefinition {
                            name: #field_name_str.to_string(),
                            type_def: #type_def,
                            documentation: #field_docs,
                            attributes: vec![#(#field_attrs),*],
                        }
                    }
                });
                
                let dependencies = extract_dependencies_from_fields(&fields_named.named);
                
                (
                    quote! { vec![#(#field_defs),*] },
                    quote! { #dependencies }
                )
            } else {
                (quote! { vec![] }, quote! { ::std::collections::HashSet::new() })
            }
        }
        Data::Enum(_) | Data::Union(_) => {
            // Handle enums and unions if needed
            (quote! { vec![] }, quote! { ::std::collections::HashSet::new() })
        }
    }
}

fn extract_type_definition(ty: &Type) -> proc_macro2::TokenStream {
    match ty {
        Type::Path(type_path) => {
            let path = &type_path.path;
            let type_name = path.segments.last().unwrap().ident.to_string();
            
            // Check for common generic types
            if let Some(segment) = path.segments.last() {
                if let syn::PathArguments::AngleBracketed(args) = &segment.arguments {
                    let generic_args: Vec<_> = args.args.iter().collect();
                    
                                    match type_name.as_str() {
                    "Option" => {
                        if let Some(GenericArgument::Type(inner_ty)) = generic_args.first() {
                            let inner_def = extract_type_definition(inner_ty);
                            return quote! {
                                    ::llm_service_core::TypeDefinition {
                                        name: "Option".to_string(),
                                        generics: vec![],
                                        is_optional: true,
                                        is_vector: false,
                                        is_hashmap: false,
                                        is_primitive: false,
                                        inner_type: Some(Box::new(#inner_def)),
                                    }
                                };
                        }
                    }
                    "Vec" => {
                        if let Some(GenericArgument::Type(inner_ty)) = generic_args.first() {
                            let inner_def = extract_type_definition(inner_ty);
                            return quote! {
                                ::llm_service_core::TypeDefinition {
                                    name: "Vec".to_string(),
                                    generics: vec![],
                                    is_optional: false,
                                    is_vector: true,
                                    is_hashmap: false,
                                    is_primitive: false,
                                    inner_type: Some(Box::new(#inner_def)),
                                }
                            };
                        }
                    }
                        "HashMap" => {
                            if generic_args.len() >= 2 {
                                let _key_def = extract_type_definition(match &generic_args[0] {
                                    GenericArgument::Type(ty) => ty,
                                    _ => panic!("HashMap key must be a type"),
                                });
                                let _value_def = extract_type_definition(match &generic_args[1] {
                                    GenericArgument::Type(ty) => ty,
                                    _ => panic!("HashMap value must be a type"),
                                });
                                
                                return quote! {
                                    ::llm_service_core::TypeDefinition {
                                        name: "HashMap".to_string(),
                                        generics: vec![],
                                        is_optional: false,
                                        is_vector: false,
                                        is_hashmap: true,
                                        is_primitive: false,
                                        inner_type: None,
                                    }
                                };
                            }
                        }
                        _ => {
                            // Custom type with generics
                            let generic_defs: Vec<_> = generic_args
                                .iter()
                                .filter_map(|arg| {
                                    if let GenericArgument::Type(ty) = arg {
                                        Some(extract_type_definition(ty))
                                    } else {
                                        None
                                    }
                                })
                                .collect();
                            
                            return quote! {
                                ::llm_service_core::TypeDefinition {
                                    name: #type_name.to_string(),
                                    generics: vec![#(#generic_defs),*],
                                    is_optional: false,
                                    is_vector: false,
                                    is_hashmap: false,
                                    is_primitive: false,
                                    inner_type: None,
                                }
                            };
                        }
                    }
                }
            }
            
            // Handle primitive types and simple custom types
            let is_primitive = matches!(
                type_name.as_str(),
                "i8" | "i16" | "i32" | "i64" | "i128" | "isize" |
                "u8" | "u16" | "u32" | "u64" | "u128" | "usize" |
                "f32" | "f64" | "bool" | "char" | "str" | "String"
            );
            
            quote! {
                ::llm_service_core::TypeDefinition {
                    name: #type_name.to_string(),
                    generics: vec![],
                    is_optional: false,
                    is_vector: false,
                    is_hashmap: false,
                    is_primitive: #is_primitive,
                    inner_type: None,
                }
            }
        }
        Type::Reference(type_ref) => {
            let inner_def = extract_type_definition(&type_ref.elem);
            quote! {
                ::llm_service_core::TypeDefinition {
                    name: "Reference".to_string(),
                    generics: vec![],
                    is_optional: false,
                    is_vector: false,
                    is_hashmap: false,
                    is_primitive: false,
                    inner_type: Some(Box::new(#inner_def)),
                }
            }
        }
        _ => {
            quote! {
                ::llm_service_core::TypeDefinition {
                    name: "Unknown".to_string(),
                    generics: vec![],
                    is_optional: false,
                    is_vector: false,
                    is_hashmap: false,
                    is_primitive: false,
                    inner_type: None,
                }
            }
        }
    }
}

fn extract_field_attributes(attrs: &[Attribute]) -> Vec<String> {
    attrs
        .iter()
        .filter_map(|attr| {
            let path = attr.path();
            if !path.is_ident("doc") && !path.is_ident("model") {
                Some(path.segments.iter().map(|s| s.ident.to_string()).collect::<Vec<_>>().join("::"))
            } else {
                None
            }
        })
        .collect()
}

fn extract_dependencies_from_fields(fields: &Punctuated<Field, Comma>) -> proc_macro2::TokenStream {
    let dependencies: HashSet<String> = fields
        .iter()
        .filter_map(|field| {
            extract_custom_types_from_field(&field.ty)
        })
        .collect();
    
    let deps_vec: Vec<String> = dependencies.into_iter().collect();
    quote! {
        {
            let mut deps = ::std::collections::HashSet::new();
            #(deps.insert(#deps_vec.to_string());)*
            deps
        }
    }
}

fn extract_custom_types_from_field(ty: &Type) -> Option<String> {
    match ty {
        Type::Path(type_path) => {
            let path = &type_path.path;
            let type_name = path.segments.last().unwrap().ident.to_string();
            
            // Skip primitive types and standard library types
            if matches!(
                type_name.as_str(),
                "i8" | "i16" | "i32" | "i64" | "i128" | "isize" |
                "u8" | "u16" | "u32" | "u64" | "u128" | "usize" |
                "f32" | "f64" | "bool" | "char" | "str" | "String" |
                "Option" | "Vec" | "HashMap" | "Box" | "Arc" | "Rc"
            ) {
                return None;
            }
            
            // Check if it's a generic type
            if let Some(segment) = path.segments.last() {
                if let syn::PathArguments::AngleBracketed(args) = &segment.arguments {
                    for arg in &args.args {
                        if let GenericArgument::Type(inner_ty) = arg {
                            if let Some(_inner_dep) = extract_custom_types_from_field(inner_ty) {
                                // We'll collect the inner dependencies separately
                            }
                        }
                    }
                }
            }
            
            Some(type_name)
        }
        Type::Reference(type_ref) => {
            extract_custom_types_from_field(&type_ref.elem)
        }
        _ => None,
    }
}

fn generate_impl_block(input: &DeriveInput, model_definition: &proc_macro2::TokenStream) -> proc_macro2::TokenStream {
    let name = &input.ident;
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();
    
    quote! {
        impl #impl_generics ::llm_service_core::ModelExtractor for #name #ty_generics #where_clause {
            fn get_model_definition() -> ::llm_service_core::ModelDefinition {
                #model_definition
            }
            
            fn get_model_dependencies() -> ::std::collections::HashSet<String> {
                Self::get_model_definition().dependencies
            }
        }
    }
}