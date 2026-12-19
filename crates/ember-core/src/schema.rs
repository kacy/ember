//! Schema registry for protobuf message validation.
//!
//! Stores compiled `FileDescriptorSet` descriptors so that ember can
//! validate protobuf values at write time and return typed metadata
//! on reads. Users register schemas via `PROTO.REGISTER` and the
//! registry is shared (behind an `Arc<RwLock>`) across all connections.
//!
//! Only compiled when the `protobuf` feature is enabled.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use bytes::Bytes;
use ember_protocol::Frame;
use prost_reflect::prost::Message;
use prost_reflect::{
    DescriptorPool, DynamicMessage, FieldDescriptor, Kind, MessageDescriptor, ReflectMessage,
};
use smallvec::SmallVec;
use thiserror::Error;

/// Maximum allowed size for a `FileDescriptorSet` in bytes (10 MB).
/// Prevents a single PROTO.REGISTER from consuming unbounded memory.
const MAX_DESCRIPTOR_BYTES: usize = 10 * 1024 * 1024;

/// Maximum combined size of all registered `FileDescriptorSet`s in bytes (128 MB).
/// Prevents registering many 10 MB schemas up to `MAX_SCHEMAS`.
const MAX_TOTAL_DESCRIPTOR_BYTES: usize = 128 * 1024 * 1024;

/// Maximum number of segments in a dot-separated field path.
/// Deep nesting beyond this is almost certainly a bug or an abuse vector.
const MAX_FIELD_PATH_DEPTH: usize = 16;

/// Maximum allowed size for a single proto value in bytes (64 MB).
/// Prevents a single PROTO.SET or RESTORE from exhausting shard memory.
pub(crate) const MAX_PROTO_VALUE_BYTES: usize = 64 * 1024 * 1024;

/// Maximum number of schemas that can be registered.
/// Prevents unbounded growth of the schema registry.
const MAX_SCHEMAS: usize = 1024;

/// Errors that can occur during schema operations.
#[derive(Debug, Error)]
pub enum SchemaError {
    #[error("invalid descriptor: {0}")]
    InvalidDescriptor(String),

    #[error("unknown message type: {0}")]
    UnknownMessageType(String),

    #[error("validation failed: {0}")]
    ValidationFailed(String),

    #[error("schema already registered: {0}")]
    AlreadyExists(String),

    #[error("field not found: {0}")]
    FieldNotFound(String),

    #[error("descriptor too large: {0} bytes (max {1})")]
    DescriptorTooLarge(usize, usize),

    #[error("field path too deep: {0} segments (max {1})")]
    PathTooDeep(usize, usize),

    #[error("proto value too large: {0} bytes (max {1})")]
    ValueTooLarge(usize, usize),

    #[error("schema limit reached: {0} schemas (max {1})")]
    TooManySchemas(usize, usize),

    #[error("total schema descriptors too large: {0} bytes (max {1})")]
    TotalDescriptorsTooLarge(usize, usize),
}

/// A registered schema: the raw descriptor bytes and its message type names.
struct RegisteredSchema {
    /// Raw `FileDescriptorSet` bytes, kept for persistence.
    descriptor_bytes: Bytes,
    /// All message type full names in this schema.
    message_types: Vec<String>,
}

/// Registry of protobuf schemas.
///
/// Each schema is identified by a user-chosen name (e.g. "users/v1")
/// and contains one or more message type definitions.
pub struct SchemaRegistry {
    schemas: HashMap<String, RegisteredSchema>,
    /// Flattened index of message type full name -> descriptor, built from
    /// all registered schemas. Turns `find_message` from O(schemas) to O(1).
    message_cache: HashMap<String, MessageDescriptor>,
    /// Total raw descriptor bytes stored across all registered schemas.
    total_descriptor_bytes: usize,
}

/// Thread-safe handle to a shared schema registry.
pub type SharedSchemaRegistry = Arc<RwLock<SchemaRegistry>>;

impl SchemaRegistry {
    /// Creates an empty registry.
    pub fn new() -> Self {
        Self {
            schemas: HashMap::new(),
            message_cache: HashMap::new(),
            total_descriptor_bytes: 0,
        }
    }

    /// Creates a new `SharedSchemaRegistry` wrapped in `Arc<RwLock>`.
    pub fn shared() -> SharedSchemaRegistry {
        Arc::new(RwLock::new(Self::new()))
    }

    /// Registers a schema from compiled `FileDescriptorSet` bytes.
    ///
    /// Returns the list of message type names defined in the schema.
    /// Fails if the name is already registered or the descriptor is invalid.
    pub fn register(
        &mut self,
        name: String,
        descriptor_bytes: Bytes,
    ) -> Result<Vec<String>, SchemaError> {
        self.register_with_limits(
            name,
            descriptor_bytes,
            MAX_DESCRIPTOR_BYTES,
            MAX_TOTAL_DESCRIPTOR_BYTES,
        )
    }

    #[cfg(test)]
    fn register_with_limit(
        &mut self,
        name: String,
        descriptor_bytes: Bytes,
        max_descriptor_bytes: usize,
    ) -> Result<Vec<String>, SchemaError> {
        self.register_with_limits(
            name,
            descriptor_bytes,
            max_descriptor_bytes,
            MAX_TOTAL_DESCRIPTOR_BYTES,
        )
    }

    fn register_with_limits(
        &mut self,
        name: String,
        descriptor_bytes: Bytes,
        max_descriptor_bytes: usize,
        max_total_descriptor_bytes: usize,
    ) -> Result<Vec<String>, SchemaError> {
        if self.schemas.contains_key(&name) {
            return Err(SchemaError::AlreadyExists(name));
        }

        if self.schemas.len() >= MAX_SCHEMAS {
            return Err(SchemaError::TooManySchemas(self.schemas.len(), MAX_SCHEMAS));
        }

        if descriptor_bytes.len() > max_descriptor_bytes {
            return Err(SchemaError::DescriptorTooLarge(
                descriptor_bytes.len(),
                max_descriptor_bytes,
            ));
        }

        let new_total = self
            .total_descriptor_bytes
            .saturating_add(descriptor_bytes.len());
        if new_total > max_total_descriptor_bytes {
            return Err(SchemaError::TotalDescriptorsTooLarge(
                new_total,
                max_total_descriptor_bytes,
            ));
        }

        self.decode_and_insert(name, descriptor_bytes, true)
    }

    /// Validates that `data` is a valid encoding of `message_type`.
    ///
    /// Checks the value size limit before decoding.
    /// Searches all registered schemas for the type name.
    pub fn validate(&self, message_type: &str, data: &[u8]) -> Result<(), SchemaError> {
        self.validate_with_limit(message_type, data, MAX_PROTO_VALUE_BYTES)
    }

    fn validate_with_limit(
        &self,
        message_type: &str,
        data: &[u8],
        max_value_bytes: usize,
    ) -> Result<(), SchemaError> {
        if data.len() > max_value_bytes {
            return Err(SchemaError::ValueTooLarge(data.len(), max_value_bytes));
        }
        let _ = self.decode_message(message_type, data)?;
        Ok(())
    }

    /// Returns the names of all registered schemas.
    pub fn schema_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.schemas.keys().cloned().collect();
        names.sort();
        names
    }

    /// Returns the message type names defined in a schema, or `None`
    /// if the schema isn't registered.
    pub fn describe(&self, name: &str) -> Option<Vec<String>> {
        self.schemas.get(name).map(|s| s.message_types.clone())
    }

    /// Iterates over all schemas, yielding `(name, descriptor_bytes)`.
    /// Used for persistence (snapshot/AOF).
    pub fn iter_schemas(&self) -> impl Iterator<Item = (&str, &Bytes)> {
        self.schemas
            .iter()
            .map(|(name, schema)| (name.as_str(), &schema.descriptor_bytes))
    }

    /// Restores a schema during recovery. Skips duplicates silently
    /// (idempotent — safe for AOF replay).
    pub fn restore(&mut self, name: String, descriptor_bytes: Bytes) {
        if self.schemas.contains_key(&name) {
            return;
        }
        if let Err(e) = self.decode_and_insert(name.clone(), descriptor_bytes, false) {
            tracing::warn!(schema = %name, "failed to restore schema: {e}");
        }
    }

    /// Decodes a `FileDescriptorSet` and inserts the schema and its message
    /// descriptors into the registry.
    fn decode_and_insert(
        &mut self,
        name: String,
        descriptor_bytes: Bytes,
        require_messages: bool,
    ) -> Result<Vec<String>, SchemaError> {
        let pool = DescriptorPool::decode(descriptor_bytes.as_ref())
            .map_err(|e| SchemaError::InvalidDescriptor(e.to_string()))?;

        let message_types: Vec<String> = pool
            .all_messages()
            .map(|m| m.full_name().to_owned())
            .collect();

        if require_messages && message_types.is_empty() {
            return Err(SchemaError::InvalidDescriptor(
                "no message types found in descriptor".into(),
            ));
        }

        for desc in pool.all_messages() {
            self.message_cache.insert(desc.full_name().to_owned(), desc);
        }

        let len = descriptor_bytes.len();
        self.schemas.insert(
            name,
            RegisteredSchema {
                descriptor_bytes,
                message_types: message_types.clone(),
            },
        );
        self.total_descriptor_bytes = self.total_descriptor_bytes.saturating_add(len);

        Ok(message_types)
    }

    /// Reads a single field from an encoded protobuf message.
    ///
    /// Decodes the message using the schema registry, walks the dot-separated
    /// `field_path` to the target field, and converts the value to a RESP3
    /// frame. Returns an error for complex types (message, list, map) — those
    /// require `PROTO.GET` for full deserialization.
    pub fn get_field(
        &self,
        type_name: &str,
        data: &[u8],
        field_path: &str,
    ) -> Result<Frame, SchemaError> {
        let msg = self.decode_message(type_name, data)?;
        let (value, field_desc) = resolve_field_path(&msg, field_path)?;
        value_to_frame(&value, &field_desc)
    }

    /// Reads a scalar field from an encoded protobuf message and returns it
    /// as a `String` suitable for equality comparison in `PROTO.FIND`.
    ///
    /// Booleans are represented as `"true"` / `"false"`, integers as their
    /// decimal string, floats via Rust's default `Display`, and strings
    /// verbatim. Returns an error for complex types (message, list, map).
    pub fn get_field_str(
        &self,
        type_name: &str,
        data: &[u8],
        field_path: &str,
    ) -> Result<String, SchemaError> {
        let msg = self.decode_message(type_name, data)?;
        let (value, field_desc) = resolve_field_path(&msg, field_path)?;
        value_to_comparison_string(&value, &field_desc)
    }

    /// Updates a single scalar field in an encoded protobuf message.
    ///
    /// Decodes the message, walks the dot-separated `field_path`, parses
    /// `raw_value` according to the field's type descriptor, sets the field,
    /// and re-encodes the message. Returns the new encoded bytes.
    ///
    /// Only supports scalar fields — repeated, map, and message fields
    /// return an error directing clients to use `PROTO.SET`.
    pub fn set_field(
        &self,
        type_name: &str,
        data: &[u8],
        field_path: &str,
        raw_value: &str,
    ) -> Result<Bytes, SchemaError> {
        let mut msg = self.decode_message(type_name, data)?;
        let (parent, leaf_desc) = resolve_field_path_mut(&mut msg, field_path)?;
        let parsed = parse_field_value(raw_value, &leaf_desc)?;
        parent.set_field(&leaf_desc, parsed);
        encode_message(&msg)
    }

    /// Clears a single field in an encoded protobuf message, resetting it
    /// to its default value.
    ///
    /// Decodes the message, walks the dot-separated `field_path`, clears the
    /// leaf field, and re-encodes. Returns the new encoded bytes.
    pub fn clear_field(
        &self,
        type_name: &str,
        data: &[u8],
        field_path: &str,
    ) -> Result<Bytes, SchemaError> {
        let mut msg = self.decode_message(type_name, data)?;
        let (parent, leaf_desc) = resolve_field_path_mut(&mut msg, field_path)?;
        parent.clear_field(&leaf_desc);
        encode_message(&msg)
    }

    /// Decodes `data` into a `DynamicMessage` for `type_name`.
    fn decode_message(&self, type_name: &str, data: &[u8]) -> Result<DynamicMessage, SchemaError> {
        let descriptor = self.find_message(type_name)?;
        DynamicMessage::decode(descriptor, data)
            .map_err(|e| SchemaError::ValidationFailed(e.to_string()))
    }

    /// Looks up a message descriptor by full name. O(1) via the
    /// flattened `message_cache` built during registration.
    fn find_message(&self, message_type: &str) -> Result<MessageDescriptor, SchemaError> {
        self.message_cache
            .get(message_type)
            .cloned()
            .ok_or_else(|| SchemaError::UnknownMessageType(message_type.to_owned()))
    }
}

/// Encodes a `DynamicMessage` into serialized protobuf bytes.
fn encode_message(msg: &DynamicMessage) -> Result<Bytes, SchemaError> {
    let mut buf = Vec::with_capacity(msg.encoded_len());
    msg.encode(&mut buf)
        .map_err(|e| SchemaError::ValidationFailed(format!("re-encode failed: {e}")))?;
    Ok(Bytes::from(buf))
}

/// Splits and validates a dot-separated field path without heap allocation
/// for paths within [`MAX_FIELD_PATH_DEPTH`].
fn parse_field_path(path: &str) -> Result<SmallVec<[&str; MAX_FIELD_PATH_DEPTH]>, SchemaError> {
    if path.is_empty() {
        return Err(SchemaError::FieldNotFound("empty field path".into()));
    }

    let mut segments = SmallVec::<[&str; MAX_FIELD_PATH_DEPTH]>::new();
    for seg in path.split('.') {
        if seg.is_empty() {
            return Err(SchemaError::FieldNotFound(format!(
                "invalid field path '{path}': empty segment"
            )));
        }
        segments.push(seg);
    }

    if segments.len() > MAX_FIELD_PATH_DEPTH {
        return Err(SchemaError::PathTooDeep(
            segments.len(),
            MAX_FIELD_PATH_DEPTH,
        ));
    }

    Ok(segments)
}

/// Walks a dot-separated field path through a `DynamicMessage`, returning
/// the leaf value (owned) and its field descriptor.
///
/// Intermediate path segments must be message-typed fields. Present nested
/// messages are borrowed directly without cloning the root message.
fn resolve_field_path(
    msg: &DynamicMessage,
    path: &str,
) -> Result<(prost_reflect::Value, FieldDescriptor), SchemaError> {
    let segments = parse_field_path(path)?;
    let (leaf, parents) = segments
        .split_last()
        .ok_or_else(|| SchemaError::FieldNotFound("empty field path".into()))?;

    let mut current = Cow::Borrowed(msg);
    for &segment in parents {
        let field_desc = current
            .descriptor()
            .get_field_by_name(segment)
            .ok_or_else(|| SchemaError::FieldNotFound(segment.to_owned()))?;

        current = match current {
            Cow::Borrowed(m) => match m.get_field(&field_desc) {
                Cow::Borrowed(prost_reflect::Value::Message(nested)) => Cow::Borrowed(nested),
                Cow::Owned(prost_reflect::Value::Message(nested)) => Cow::Owned(nested),
                _ => {
                    return Err(SchemaError::FieldNotFound(format!(
                        "'{segment}' is not a message field, cannot traverse further"
                    )));
                }
            },
            Cow::Owned(m) => match m.get_field(&field_desc).into_owned() {
                prost_reflect::Value::Message(nested) => Cow::Owned(nested),
                _ => {
                    return Err(SchemaError::FieldNotFound(format!(
                        "'{segment}' is not a message field, cannot traverse further"
                    )));
                }
            },
        };
    }

    let field_desc = current
        .descriptor()
        .get_field_by_name(leaf)
        .ok_or_else(|| SchemaError::FieldNotFound((*leaf).to_owned()))?;
    let value = current.get_field(&field_desc).into_owned();
    Ok((value, field_desc))
}

/// Converts a `prost_reflect::Value` + its field descriptor into a RESP3 frame.
///
/// Scalar types are mapped to native RESP3 types. Complex types (message,
/// repeated, map) return an error directing clients to use `PROTO.GET`.
fn value_to_frame(
    value: &prost_reflect::Value,
    field_desc: &FieldDescriptor,
) -> Result<Frame, SchemaError> {
    match value {
        prost_reflect::Value::String(s) => Ok(Frame::Bulk(Bytes::from(s.clone()))),
        prost_reflect::Value::Bytes(b) => Ok(Frame::Bulk(b.clone())),
        prost_reflect::Value::I32(n) => Ok(Frame::Integer(i64::from(*n))),
        prost_reflect::Value::I64(n) => Ok(Frame::Integer(*n)),
        prost_reflect::Value::U32(n) => Ok(Frame::Integer(i64::from(*n))),
        prost_reflect::Value::U64(n) => {
            // RESP3 integers are signed 64-bit; large u64 values would wrap
            match i64::try_from(*n) {
                Ok(i) => Ok(Frame::Integer(i)),
                Err(_) => Ok(Frame::Bulk(Bytes::from(n.to_string()))),
            }
        }
        prost_reflect::Value::F32(n) => Ok(Frame::Bulk(Bytes::from(format!("{n}")))),
        prost_reflect::Value::F64(n) => Ok(Frame::Bulk(Bytes::from(format!("{n}")))),
        prost_reflect::Value::Bool(b) => Ok(Frame::Integer(i64::from(*b))),
        prost_reflect::Value::EnumNumber(n) => {
            if let Kind::Enum(enum_desc) = field_desc.kind() {
                if let Some(val) = enum_desc.get_value(*n) {
                    return Ok(Frame::Bulk(Bytes::from(val.name().to_owned())));
                }
            }
            Ok(Frame::Integer(i64::from(*n)))
        }
        prost_reflect::Value::Message(_) => Err(SchemaError::ValidationFailed(
            "use PROTO.GET for nested message fields".into(),
        )),
        prost_reflect::Value::List(_) => Err(SchemaError::ValidationFailed(
            "use PROTO.GET for repeated fields".into(),
        )),
        prost_reflect::Value::Map(_) => Err(SchemaError::ValidationFailed(
            "use PROTO.GET for map fields".into(),
        )),
    }
}

/// Converts a prost_reflect scalar value to a `String` for comparison in
/// `PROTO.FIND`. Booleans become `"true"` / `"false"`, integers and floats
/// use their decimal representation, strings are returned verbatim.
/// Returns an error for complex types.
fn value_to_comparison_string(
    value: &prost_reflect::Value,
    field_desc: &FieldDescriptor,
) -> Result<String, SchemaError> {
    match value {
        prost_reflect::Value::String(s) => Ok(s.clone()),
        prost_reflect::Value::Bytes(b) => Ok(String::from_utf8_lossy(b).into_owned()),
        prost_reflect::Value::I32(n) => Ok(n.to_string()),
        prost_reflect::Value::I64(n) => Ok(n.to_string()),
        prost_reflect::Value::U32(n) => Ok(n.to_string()),
        prost_reflect::Value::U64(n) => Ok(n.to_string()),
        prost_reflect::Value::F32(n) => Ok(n.to_string()),
        prost_reflect::Value::F64(n) => Ok(n.to_string()),
        prost_reflect::Value::Bool(b) => Ok(if *b { "true" } else { "false" }.into()),
        prost_reflect::Value::EnumNumber(n) => {
            if let Kind::Enum(enum_desc) = field_desc.kind() {
                if let Some(val) = enum_desc.get_value(*n) {
                    return Ok(val.name().to_owned());
                }
            }
            Ok(n.to_string())
        }
        prost_reflect::Value::Message(_) => Err(SchemaError::ValidationFailed(
            "PROTO.FIND does not support nested message fields".into(),
        )),
        prost_reflect::Value::List(_) => Err(SchemaError::ValidationFailed(
            "PROTO.FIND does not support repeated fields".into(),
        )),
        prost_reflect::Value::Map(_) => Err(SchemaError::ValidationFailed(
            "PROTO.FIND does not support map fields".into(),
        )),
    }
}

/// Walks a dot-separated field path through a mutable `DynamicMessage`,
/// returning the parent message (mutably) and the leaf field descriptor.
/// Used by `set_field` and `clear_field`.
fn resolve_field_path_mut<'a>(
    msg: &'a mut DynamicMessage,
    path: &str,
) -> Result<(&'a mut DynamicMessage, FieldDescriptor), SchemaError> {
    let segments = parse_field_path(path)?;
    let (leaf, parents) = segments
        .split_last()
        .ok_or_else(|| SchemaError::FieldNotFound("empty field path".into()))?;

    let mut current = msg;
    for &segment in parents {
        let field_desc = current
            .descriptor()
            .get_field_by_name(segment)
            .ok_or_else(|| SchemaError::FieldNotFound(segment.to_owned()))?;

        // A repeated or map field holds a list or map, not a single message.
        let nested_desc = match field_desc.kind() {
            Kind::Message(desc) if !field_desc.is_list() && !field_desc.is_map() => desc,
            _ => {
                return Err(SchemaError::FieldNotFound(format!(
                    "'{segment}' is not a message field, cannot traverse further"
                )));
            }
        };

        if !current.has_field(&field_desc) {
            current.set_field(
                &field_desc,
                prost_reflect::Value::Message(DynamicMessage::new(nested_desc)),
            );
        }

        current = match current.get_field_mut(&field_desc) {
            prost_reflect::Value::Message(nested) => nested,
            _ => {
                return Err(SchemaError::FieldNotFound(format!(
                    "'{segment}' is not a message field"
                )));
            }
        };
    }

    let leaf_desc = current
        .descriptor()
        .get_field_by_name(leaf)
        .ok_or_else(|| SchemaError::FieldNotFound((*leaf).to_owned()))?;

    Ok((current, leaf_desc))
}

/// Parses a raw string value into a `prost_reflect::Value` based on the
/// field descriptor's type. Only supports scalar types.
fn parse_field_value(
    raw: &str,
    field_desc: &FieldDescriptor,
) -> Result<prost_reflect::Value, SchemaError> {
    if field_desc.is_list() || field_desc.is_map() {
        return Err(SchemaError::ValidationFailed(
            "use PROTO.SET for repeated/map fields".into(),
        ));
    }

    match field_desc.kind() {
        Kind::String => Ok(prost_reflect::Value::String(raw.to_owned())),
        Kind::Bytes => Ok(prost_reflect::Value::Bytes(Bytes::from(raw.to_owned()))),
        Kind::Bool => match raw {
            "true" | "1" => Ok(prost_reflect::Value::Bool(true)),
            "false" | "0" => Ok(prost_reflect::Value::Bool(false)),
            _ => Err(SchemaError::ValidationFailed(format!(
                "invalid bool value: '{raw}' (expected true/false/1/0)"
            ))),
        },
        Kind::Int32 | Kind::Sint32 | Kind::Sfixed32 => {
            let n: i32 = raw
                .parse()
                .map_err(|e| SchemaError::ValidationFailed(format!("invalid int32 value: {e}")))?;
            Ok(prost_reflect::Value::I32(n))
        }
        Kind::Int64 | Kind::Sint64 | Kind::Sfixed64 => {
            let n: i64 = raw
                .parse()
                .map_err(|e| SchemaError::ValidationFailed(format!("invalid int64 value: {e}")))?;
            Ok(prost_reflect::Value::I64(n))
        }
        Kind::Uint32 | Kind::Fixed32 => {
            let n: u32 = raw
                .parse()
                .map_err(|e| SchemaError::ValidationFailed(format!("invalid uint32 value: {e}")))?;
            Ok(prost_reflect::Value::U32(n))
        }
        Kind::Uint64 | Kind::Fixed64 => {
            let n: u64 = raw
                .parse()
                .map_err(|e| SchemaError::ValidationFailed(format!("invalid uint64 value: {e}")))?;
            Ok(prost_reflect::Value::U64(n))
        }
        Kind::Float => {
            let n: f32 = raw
                .parse()
                .map_err(|e| SchemaError::ValidationFailed(format!("invalid float value: {e}")))?;
            Ok(prost_reflect::Value::F32(n))
        }
        Kind::Double => {
            let n: f64 = raw
                .parse()
                .map_err(|e| SchemaError::ValidationFailed(format!("invalid double value: {e}")))?;
            Ok(prost_reflect::Value::F64(n))
        }
        Kind::Enum(enum_desc) => {
            // try name lookup first, then parse as number
            if let Some(val) = enum_desc.get_value_by_name(raw) {
                return Ok(prost_reflect::Value::EnumNumber(val.number()));
            }
            let n: i32 = raw.parse().map_err(|_| {
                SchemaError::ValidationFailed(format!(
                    "invalid enum value: '{raw}' (not a valid name or number)"
                ))
            })?;
            Ok(prost_reflect::Value::EnumNumber(n))
        }
        Kind::Message(_) => Err(SchemaError::ValidationFailed(
            "use PROTO.SET for nested message fields".into(),
        )),
    }
}

impl std::fmt::Debug for SchemaRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchemaRegistry")
            .field("schema_count", &self.schemas.len())
            .field("cached_messages", &self.message_cache.len())
            .finish()
    }
}

impl Default for SchemaRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost_reflect::prost_types::{
        DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    };

    /// Builds a minimal FileDescriptorSet containing a single message type.
    /// Uses prost-reflect's own encoding rather than shelling out to protoc.
    fn make_descriptor(package: &str, message_name: &str, field_name: &str) -> Bytes {
        let fds = FileDescriptorSet {
            file: vec![FileDescriptorProto {
                name: Some(format!("{package}.proto")),
                package: Some(package.to_owned()),
                message_type: vec![DescriptorProto {
                    name: Some(message_name.to_owned()),
                    field: vec![FieldDescriptorProto {
                        name: Some(field_name.to_owned()),
                        number: Some(1),
                        r#type: Some(9), // TYPE_STRING
                        label: Some(1),  // LABEL_OPTIONAL
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };

        let mut buf = Vec::new();
        fds.encode(&mut buf).expect("encode descriptor");
        Bytes::from(buf)
    }

    fn encode_msg(msg: &DynamicMessage) -> Vec<u8> {
        let mut buf = Vec::new();
        msg.encode(&mut buf).unwrap();
        buf
    }

    #[test]
    fn register_and_describe() {
        let mut registry = SchemaRegistry::new();
        let desc = make_descriptor("test", "User", "name");

        let types = registry.register("users".into(), desc).unwrap();
        assert_eq!(types, vec!["test.User"]);

        let described = registry.describe("users").unwrap();
        assert_eq!(described, vec!["test.User"]);
    }

    #[test]
    fn double_registration_fails() {
        let mut registry = SchemaRegistry::new();
        let desc = make_descriptor("test", "User", "name");

        registry.register("users".into(), desc.clone()).unwrap();
        let err = registry.register("users".into(), desc).unwrap_err();
        assert!(matches!(err, SchemaError::AlreadyExists(_)));
    }

    #[test]
    fn invalid_descriptor_fails() {
        let mut registry = SchemaRegistry::new();
        let err = registry
            .register("bad".into(), Bytes::from("not a protobuf"))
            .unwrap_err();
        assert!(matches!(err, SchemaError::InvalidDescriptor(_)));
    }

    #[test]
    fn validate_valid_message() {
        let mut registry = SchemaRegistry::new();
        let desc = make_descriptor("test", "User", "name");
        registry.register("users".into(), desc).unwrap();

        let msg_desc = registry.find_message("test.User").unwrap();
        let mut msg = DynamicMessage::new(msg_desc);
        msg.set_field_by_name("name", prost_reflect::Value::String("alice".into()));

        registry.validate("test.User", &encode_msg(&msg)).unwrap();
    }

    #[test]
    fn validate_unknown_type_fails() {
        let registry = SchemaRegistry::new();
        let err = registry.validate("no.Such.Type", &[]).unwrap_err();
        assert!(matches!(err, SchemaError::UnknownMessageType(_)));
    }

    #[test]
    fn schema_names_sorted() {
        let mut registry = SchemaRegistry::new();
        registry
            .register("z-schema".into(), make_descriptor("z", "Z", "val"))
            .unwrap();
        registry
            .register("a-schema".into(), make_descriptor("a", "A", "val"))
            .unwrap();

        let names = registry.schema_names();
        assert_eq!(names, vec!["a-schema", "z-schema"]);
    }

    #[test]
    fn describe_unknown_returns_none() {
        let registry = SchemaRegistry::new();
        assert!(registry.describe("nope").is_none());
    }

    #[test]
    fn restore_is_idempotent() {
        let mut registry = SchemaRegistry::new();
        let desc = make_descriptor("test", "User", "name");

        registry.restore("users".into(), desc.clone());
        registry.restore("users".into(), desc);

        assert_eq!(registry.schema_names(), vec!["users"]);
    }

    #[test]
    fn iter_schemas_returns_all() {
        let mut registry = SchemaRegistry::new();
        let desc1 = make_descriptor("a", "A", "val");
        let desc2 = make_descriptor("b", "B", "val");

        registry.register("alpha".into(), desc1).unwrap();
        registry.register("beta".into(), desc2).unwrap();

        let mut pairs: Vec<_> = registry
            .iter_schemas()
            .map(|(name, _)| name.to_owned())
            .collect();
        pairs.sort();
        assert_eq!(pairs, vec!["alpha", "beta"]);
    }

    // --- get_field tests ---

    /// Helper: encode a test.User message with the given name.
    fn encode_user(registry: &SchemaRegistry, name: &str) -> Vec<u8> {
        let msg_desc = registry.find_message("test.User").unwrap();
        let mut msg = DynamicMessage::new(msg_desc);
        msg.set_field_by_name("name", prost_reflect::Value::String(name.into()));
        encode_msg(&msg)
    }

    #[test]
    fn get_field_string() {
        let mut registry = SchemaRegistry::new();
        let desc = make_descriptor("test", "User", "name");
        registry.register("users".into(), desc).unwrap();

        let data = encode_user(&registry, "alice");
        let frame = registry.get_field("test.User", &data, "name").unwrap();
        assert_eq!(frame, Frame::Bulk(Bytes::from("alice")));
    }

    #[test]
    fn get_field_default_value() {
        let mut registry = SchemaRegistry::new();
        let desc = make_descriptor("test", "User", "name");
        registry.register("users".into(), desc).unwrap();

        let msg_desc = registry.find_message("test.User").unwrap();
        let buf = encode_msg(&DynamicMessage::new(msg_desc));

        // default string should be empty
        let frame = registry.get_field("test.User", &buf, "name").unwrap();
        assert_eq!(frame, Frame::Bulk(Bytes::from("")));
    }

    #[test]
    fn get_field_int() {
        let fds = FileDescriptorSet {
            file: vec![FileDescriptorProto {
                name: Some("test.proto".into()),
                package: Some("test".into()),
                message_type: vec![DescriptorProto {
                    name: Some("Counter".into()),
                    field: vec![FieldDescriptorProto {
                        name: Some("count".into()),
                        number: Some(1),
                        r#type: Some(5), // TYPE_INT32
                        label: Some(1),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let mut desc_buf = Vec::new();
        fds.encode(&mut desc_buf).unwrap();

        let mut registry = SchemaRegistry::new();
        registry
            .register("counters".into(), Bytes::from(desc_buf))
            .unwrap();

        let msg_desc = registry.find_message("test.Counter").unwrap();
        let mut msg = DynamicMessage::new(msg_desc);
        msg.set_field_by_name("count", prost_reflect::Value::I32(42));

        let frame = registry
            .get_field("test.Counter", &encode_msg(&msg), "count")
            .unwrap();
        assert_eq!(frame, Frame::Integer(42));
    }

    #[test]
    fn get_field_bool() {
        let fds = FileDescriptorSet {
            file: vec![FileDescriptorProto {
                name: Some("test.proto".into()),
                package: Some("test".into()),
                message_type: vec![DescriptorProto {
                    name: Some("Flag".into()),
                    field: vec![FieldDescriptorProto {
                        name: Some("active".into()),
                        number: Some(1),
                        r#type: Some(8), // TYPE_BOOL
                        label: Some(1),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let mut desc_buf = Vec::new();
        fds.encode(&mut desc_buf).unwrap();

        let mut registry = SchemaRegistry::new();
        registry
            .register("flags".into(), Bytes::from(desc_buf))
            .unwrap();

        let msg_desc = registry.find_message("test.Flag").unwrap();
        let mut msg = DynamicMessage::new(msg_desc);
        msg.set_field_by_name("active", prost_reflect::Value::Bool(true));

        let frame = registry
            .get_field("test.Flag", &encode_msg(&msg), "active")
            .unwrap();
        assert_eq!(frame, Frame::Integer(1));
    }

    /// Builds a descriptor with a nested message:
    /// Outer { Inner inner = 1; repeated Inner items = 2; }
    /// where Inner { string value = 1; }
    fn make_nested_descriptor() -> Bytes {
        let fds = FileDescriptorSet {
            file: vec![FileDescriptorProto {
                name: Some("test.proto".into()),
                package: Some("test".into()),
                message_type: vec![
                    DescriptorProto {
                        name: Some("Inner".into()),
                        field: vec![FieldDescriptorProto {
                            name: Some("value".into()),
                            number: Some(1),
                            r#type: Some(9), // TYPE_STRING
                            label: Some(1),
                            ..Default::default()
                        }],
                        ..Default::default()
                    },
                    DescriptorProto {
                        name: Some("Outer".into()),
                        field: vec![
                            FieldDescriptorProto {
                                name: Some("inner".into()),
                                number: Some(1),
                                r#type: Some(11), // TYPE_MESSAGE
                                label: Some(1),
                                type_name: Some(".test.Inner".into()),
                                ..Default::default()
                            },
                            FieldDescriptorProto {
                                name: Some("items".into()),
                                number: Some(2),
                                r#type: Some(11), // TYPE_MESSAGE
                                label: Some(3),   // LABEL_REPEATED
                                type_name: Some(".test.Inner".into()),
                                ..Default::default()
                            },
                        ],
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }],
        };
        let mut buf = Vec::new();
        fds.encode(&mut buf).unwrap();
        Bytes::from(buf)
    }

    #[test]
    fn get_field_nested_path() {
        let desc = make_nested_descriptor();
        let mut registry = SchemaRegistry::new();
        registry.register("nested".into(), desc).unwrap();

        let outer_desc = registry.find_message("test.Outer").unwrap();
        let inner_desc = registry.find_message("test.Inner").unwrap();

        let mut inner = DynamicMessage::new(inner_desc);
        inner.set_field_by_name("value", prost_reflect::Value::String("hello".into()));

        let mut outer = DynamicMessage::new(outer_desc);
        outer.set_field_by_name("inner", prost_reflect::Value::Message(inner));

        let frame = registry
            .get_field("test.Outer", &encode_msg(&outer), "inner.value")
            .unwrap();
        assert_eq!(frame, Frame::Bulk(Bytes::from("hello")));
    }

    #[test]
    fn get_field_nonexistent() {
        let mut registry = SchemaRegistry::new();
        let desc = make_descriptor("test", "User", "name");
        registry.register("users".into(), desc).unwrap();

        let data = encode_user(&registry, "alice");
        let err = registry
            .get_field("test.User", &data, "nonexistent")
            .unwrap_err();
        assert!(matches!(err, SchemaError::FieldNotFound(_)));
    }

    #[test]
    fn get_field_empty_path() {
        let mut registry = SchemaRegistry::new();
        let desc = make_descriptor("test", "User", "name");
        registry.register("users".into(), desc).unwrap();

        let data = encode_user(&registry, "alice");
        let err = registry.get_field("test.User", &data, "").unwrap_err();
        assert!(matches!(err, SchemaError::FieldNotFound(_)));
    }

    // --- set_field / clear_field tests ---

    /// Builds a descriptor with string, int32, and bool fields for mutation testing.
    fn make_multi_field_descriptor() -> Bytes {
        let fds = FileDescriptorSet {
            file: vec![FileDescriptorProto {
                name: Some("test.proto".into()),
                package: Some("test".into()),
                message_type: vec![DescriptorProto {
                    name: Some("Profile".into()),
                    field: vec![
                        FieldDescriptorProto {
                            name: Some("name".into()),
                            number: Some(1),
                            r#type: Some(9), // TYPE_STRING
                            label: Some(1),
                            ..Default::default()
                        },
                        FieldDescriptorProto {
                            name: Some("age".into()),
                            number: Some(2),
                            r#type: Some(5), // TYPE_INT32
                            label: Some(1),
                            ..Default::default()
                        },
                        FieldDescriptorProto {
                            name: Some("active".into()),
                            number: Some(3),
                            r#type: Some(8), // TYPE_BOOL
                            label: Some(1),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let mut buf = Vec::new();
        fds.encode(&mut buf).unwrap();
        Bytes::from(buf)
    }

    /// Helper: encode a test.Profile message with initial values.
    fn encode_profile(registry: &SchemaRegistry, name: &str, age: i32, active: bool) -> Vec<u8> {
        let msg_desc = registry.find_message("test.Profile").unwrap();
        let mut msg = DynamicMessage::new(msg_desc);
        msg.set_field_by_name("name", prost_reflect::Value::String(name.into()));
        msg.set_field_by_name("age", prost_reflect::Value::I32(age));
        msg.set_field_by_name("active", prost_reflect::Value::Bool(active));
        encode_msg(&msg)
    }

    #[test]
    fn set_field_string() {
        let desc = make_multi_field_descriptor();
        let mut registry = SchemaRegistry::new();
        registry.register("profiles".into(), desc).unwrap();

        let data = encode_profile(&registry, "alice", 25, true);
        let new_data = registry
            .set_field("test.Profile", &data, "name", "bob")
            .unwrap();

        let frame = registry
            .get_field("test.Profile", &new_data, "name")
            .unwrap();
        assert_eq!(frame, Frame::Bulk(Bytes::from("bob")));

        let frame = registry
            .get_field("test.Profile", &new_data, "age")
            .unwrap();
        assert_eq!(frame, Frame::Integer(25));
    }

    #[test]
    fn set_field_int32() {
        let desc = make_multi_field_descriptor();
        let mut registry = SchemaRegistry::new();
        registry.register("profiles".into(), desc).unwrap();

        let data = encode_profile(&registry, "alice", 25, true);
        let new_data = registry
            .set_field("test.Profile", &data, "age", "30")
            .unwrap();

        let frame = registry
            .get_field("test.Profile", &new_data, "age")
            .unwrap();
        assert_eq!(frame, Frame::Integer(30));
    }

    #[test]
    fn set_field_bool() {
        let desc = make_multi_field_descriptor();
        let mut registry = SchemaRegistry::new();
        registry.register("profiles".into(), desc).unwrap();

        let data = encode_profile(&registry, "alice", 25, true);
        let new_data = registry
            .set_field("test.Profile", &data, "active", "false")
            .unwrap();

        let frame = registry
            .get_field("test.Profile", &new_data, "active")
            .unwrap();
        assert_eq!(frame, Frame::Integer(0));
    }

    #[test]
    fn set_field_invalid_int_value() {
        let desc = make_multi_field_descriptor();
        let mut registry = SchemaRegistry::new();
        registry.register("profiles".into(), desc).unwrap();

        let data = encode_profile(&registry, "alice", 25, true);
        let err = registry
            .set_field("test.Profile", &data, "age", "not_a_number")
            .unwrap_err();
        assert!(matches!(err, SchemaError::ValidationFailed(_)));
    }

    #[test]
    fn set_field_nonexistent() {
        let desc = make_multi_field_descriptor();
        let mut registry = SchemaRegistry::new();
        registry.register("profiles".into(), desc).unwrap();

        let data = encode_profile(&registry, "alice", 25, true);
        let err = registry
            .set_field("test.Profile", &data, "nonexistent", "value")
            .unwrap_err();
        assert!(matches!(err, SchemaError::FieldNotFound(_)));
    }

    #[test]
    fn clear_field_resets_to_default() {
        let desc = make_multi_field_descriptor();
        let mut registry = SchemaRegistry::new();
        registry.register("profiles".into(), desc).unwrap();

        let data = encode_profile(&registry, "alice", 25, true);
        let new_data = registry.clear_field("test.Profile", &data, "name").unwrap();

        let frame = registry
            .get_field("test.Profile", &new_data, "name")
            .unwrap();
        assert_eq!(frame, Frame::Bulk(Bytes::from("")));

        let frame = registry
            .get_field("test.Profile", &new_data, "age")
            .unwrap();
        assert_eq!(frame, Frame::Integer(25));
    }

    // --- size / depth limit tests ---

    #[test]
    fn descriptor_size_limit_exceeded() {
        let mut registry = SchemaRegistry::new();
        let limit = 1024;
        let oversized = Bytes::from(vec![0u8; limit + 1]);
        let err = registry
            .register_with_limit("huge".into(), oversized, limit)
            .unwrap_err();
        assert!(matches!(err, SchemaError::DescriptorTooLarge(1025, 1024)));
    }

    #[test]
    fn field_path_depth_limit_exceeded() {
        let desc = make_nested_descriptor();
        let mut registry = SchemaRegistry::new();
        registry.register("nested".into(), desc).unwrap();

        let outer_desc = registry.find_message("test.Outer").unwrap();
        let buf = encode_msg(&DynamicMessage::new(outer_desc));

        // 17 segments exceeds the limit of 16
        let deep_path = (0..17)
            .map(|i| format!("f{i}"))
            .collect::<Vec<_>>()
            .join(".");

        let err = registry
            .get_field("test.Outer", &buf, &deep_path)
            .unwrap_err();
        assert!(matches!(err, SchemaError::PathTooDeep(17, 16)));

        let err = registry
            .set_field("test.Outer", &buf, &deep_path, "val")
            .unwrap_err();
        assert!(matches!(err, SchemaError::PathTooDeep(17, 16)));

        let err = registry
            .clear_field("test.Outer", &buf, &deep_path)
            .unwrap_err();
        assert!(matches!(err, SchemaError::PathTooDeep(17, 16)));
    }

    #[test]
    fn double_dot_path_returns_error() {
        let mut registry = SchemaRegistry::new();
        let desc = make_descriptor("test", "User", "name");
        registry.register("users".into(), desc).unwrap();

        let data = encode_user(&registry, "alice");
        let err = registry.get_field("test.User", &data, "a..b").unwrap_err();
        match err {
            SchemaError::FieldNotFound(msg) => assert!(msg.contains("empty segment"), "{msg}"),
            other => panic!("expected FieldNotFound, got {other:?}"),
        }
    }

    #[test]
    fn trailing_dot_path_returns_error() {
        let mut registry = SchemaRegistry::new();
        let desc = make_descriptor("test", "User", "name");
        registry.register("users".into(), desc).unwrap();

        let data = encode_user(&registry, "alice");
        let err = registry.get_field("test.User", &data, "name.").unwrap_err();
        match err {
            SchemaError::FieldNotFound(msg) => assert!(msg.contains("empty segment"), "{msg}"),
            other => panic!("expected FieldNotFound, got {other:?}"),
        }
    }

    // --- nested set/clear and u64 edge case tests ---

    #[test]
    fn set_field_nested_path() {
        let desc = make_nested_descriptor();
        let mut registry = SchemaRegistry::new();
        registry.register("nested".into(), desc).unwrap();

        let outer_desc = registry.find_message("test.Outer").unwrap();
        let inner_desc = registry.find_message("test.Inner").unwrap();

        let mut inner = DynamicMessage::new(inner_desc);
        inner.set_field_by_name("value", prost_reflect::Value::String("hello".into()));
        let mut outer = DynamicMessage::new(outer_desc);
        outer.set_field_by_name("inner", prost_reflect::Value::Message(inner));

        let new_data = registry
            .set_field("test.Outer", &encode_msg(&outer), "inner.value", "world")
            .unwrap();

        let frame = registry
            .get_field("test.Outer", &new_data, "inner.value")
            .unwrap();
        assert_eq!(frame, Frame::Bulk(Bytes::from("world")));
    }

    #[test]
    fn clear_field_nested_path() {
        let desc = make_nested_descriptor();
        let mut registry = SchemaRegistry::new();
        registry.register("nested".into(), desc).unwrap();

        let outer_desc = registry.find_message("test.Outer").unwrap();
        let inner_desc = registry.find_message("test.Inner").unwrap();

        let mut inner = DynamicMessage::new(inner_desc);
        inner.set_field_by_name("value", prost_reflect::Value::String("hello".into()));
        let mut outer = DynamicMessage::new(outer_desc);
        outer.set_field_by_name("inner", prost_reflect::Value::Message(inner));

        let new_data = registry
            .clear_field("test.Outer", &encode_msg(&outer), "inner.value")
            .unwrap();

        let frame = registry
            .get_field("test.Outer", &new_data, "inner.value")
            .unwrap();
        assert_eq!(frame, Frame::Bulk(Bytes::from("")));
    }

    #[test]
    fn set_field_nested_creates_intermediate() {
        let desc = make_nested_descriptor();
        let mut registry = SchemaRegistry::new();
        registry.register("nested".into(), desc).unwrap();

        let outer_desc = registry.find_message("test.Outer").unwrap();
        let buf = encode_msg(&DynamicMessage::new(outer_desc));

        let new_data = registry
            .set_field("test.Outer", &buf, "inner.value", "auto")
            .unwrap();

        let frame = registry
            .get_field("test.Outer", &new_data, "inner.value")
            .unwrap();
        assert_eq!(frame, Frame::Bulk(Bytes::from("auto")));
    }

    #[test]
    fn paths_through_repeated_fields_are_refused() {
        let mut registry = SchemaRegistry::new();
        registry
            .register("nested".into(), make_nested_descriptor())
            .unwrap();
        for path in ["items.value", "items.value.deeper"] {
            assert!(registry.set_field("test.Outer", &[], path, "x").is_err());
            assert!(registry.clear_field("test.Outer", &[], path).is_err());
        }
    }

    /// Builds a descriptor with a single uint64 field.
    fn make_uint64_descriptor() -> Bytes {
        let fds = FileDescriptorSet {
            file: vec![FileDescriptorProto {
                name: Some("test.proto".into()),
                package: Some("test".into()),
                message_type: vec![DescriptorProto {
                    name: Some("BigNum".into()),
                    field: vec![FieldDescriptorProto {
                        name: Some("val".into()),
                        number: Some(1),
                        r#type: Some(4), // TYPE_UINT64
                        label: Some(1),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let mut buf = Vec::new();
        fds.encode(&mut buf).unwrap();
        Bytes::from(buf)
    }

    #[test]
    fn u64_overflow_returns_bulk_string() {
        let desc = make_uint64_descriptor();
        let mut registry = SchemaRegistry::new();
        registry.register("bignums".into(), desc).unwrap();

        let msg_desc = registry.find_message("test.BigNum").unwrap();
        let mut msg = DynamicMessage::new(msg_desc);
        msg.set_field_by_name("val", prost_reflect::Value::U64(u64::MAX));

        let frame = registry
            .get_field("test.BigNum", &encode_msg(&msg), "val")
            .unwrap();
        assert_eq!(frame, Frame::Bulk(Bytes::from("18446744073709551615")));
    }

    #[test]
    fn u64_fits_in_i64_returns_integer() {
        let desc = make_uint64_descriptor();
        let mut registry = SchemaRegistry::new();
        registry.register("bignums".into(), desc).unwrap();

        let msg_desc = registry.find_message("test.BigNum").unwrap();
        let mut msg = DynamicMessage::new(msg_desc);
        msg.set_field_by_name("val", prost_reflect::Value::U64(42));

        let frame = registry
            .get_field("test.BigNum", &encode_msg(&msg), "val")
            .unwrap();
        assert_eq!(frame, Frame::Integer(42));
    }

    // --- value size limit / schema count limit tests ---

    #[test]
    fn value_too_large_rejected() {
        let mut registry = SchemaRegistry::new();
        let desc = make_descriptor("test", "User", "name");
        registry.register("users".into(), desc).unwrap();

        let limit = 1024;
        let oversized = vec![0u8; limit + 1];
        let err = registry
            .validate_with_limit("test.User", &oversized, limit)
            .unwrap_err();
        assert!(matches!(err, SchemaError::ValueTooLarge(1025, 1024)));
    }

    #[test]
    fn value_at_limit_allowed() {
        let mut registry = SchemaRegistry::new();
        let desc = make_descriptor("test", "User", "name");
        registry.register("users".into(), desc).unwrap();

        // A value exactly at the limit passes the size check (it fails
        // protobuf decoding instead of ValueTooLarge).
        let limit = 1024;
        let at_limit = vec![0u8; limit];
        let err = registry
            .validate_with_limit("test.User", &at_limit, limit)
            .unwrap_err();
        assert!(
            !matches!(err, SchemaError::ValueTooLarge(_, _)),
            "expected validation error, not size limit"
        );
    }

    #[test]
    fn schema_count_limit() {
        let mut registry = SchemaRegistry::new();

        for i in 0..MAX_SCHEMAS {
            let desc = make_descriptor(&format!("pkg{i}"), &format!("Msg{i}"), "val");
            registry
                .register(format!("schema-{i}"), desc)
                .unwrap_or_else(|e| panic!("failed to register schema {i}: {e}"));
        }

        let desc = make_descriptor("overflow", "Overflow", "val");
        let err = registry.register("overflow".into(), desc).unwrap_err();
        assert!(matches!(err, SchemaError::TooManySchemas(_, _)));
    }

    #[test]
    fn total_descriptor_bytes_limit() {
        let mut registry = SchemaRegistry::new();
        let desc1 = make_descriptor("pkg1", "Msg1", "val");
        let desc2 = make_descriptor("pkg2", "Msg2", "val");
        let max_total = desc1.len() + desc2.len() - 1;

        registry
            .register_with_limits("s1".into(), desc1.clone(), MAX_DESCRIPTOR_BYTES, max_total)
            .unwrap();
        let err = registry
            .register_with_limits("s2".into(), desc2.clone(), MAX_DESCRIPTOR_BYTES, max_total)
            .unwrap_err();
        assert!(matches!(err, SchemaError::TotalDescriptorsTooLarge(_, m) if m == max_total));
        assert_eq!(registry.total_descriptor_bytes, desc1.len());
    }
}
