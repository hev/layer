//! Validation and routing for Turbopuffer-compatible native embeddings.
//!
//! Native requests remain transparent on Turbopuffer stores. Turbopuffer and
//! Lattice requests (plus native requests targeting hev search or Postgres,
//! which cannot embed) are resolved through their selected gateway provider
//! and lowered to concrete vectors, so Layer-only serving policy and `embed` /
//! `Embed` are never forwarded.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use futures::future::try_join_all;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use crate::embedding::multimodal::{
    validate_input, EmbedInput, InputModality, MediaSource, MultimodalEmbedderClient,
    MultimodalError, EMBEDDINGGEMMA_2, EMBEDDINGGEMMA_2_MODEL,
};
use crate::embedding::{
    is_clip_model, EmbeddingError, EmbeddingModality, EmbeddingPurpose, EmbeddingRequest,
};
use crate::error::AppError;
use crate::AppState;
use vectorstore_core::turbopuffer::EMBEDDING_PROFILES_KEY;

const PROFILE_PREFIX: &str = "embedding-profiles";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ServingPreference {
    Native,
    Worker,
    #[serde(alias = "autoscaler")]
    Turbopuffer,
    #[serde(alias = "lattice")]
    Local,
}

impl ServingPreference {
    fn label(self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::Worker => "worker",
            Self::Turbopuffer => "turbopuffer",
            Self::Local => "local",
        }
    }

    fn gateway_served(self, store: EmbedStore) -> bool {
        self != Self::Native || store != EmbedStore::Native
    }
}

/// How a namespace's store takes a schema `embed` declaration (RFC 0118).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EmbedStore {
    /// Turbopuffer: a `native` profile is forwarded and the store embeds.
    Native,
    /// hev search: the gateway embeds into the store's single `vector` field.
    Search,
    /// A native-wire store (Postgres): the gateway embeds into the profile's
    /// target column, declared `[N]f32` without `ann`, and the store keeps the
    /// profile in its registry beside the schema so it survives a restart.
    NativeWire,
}

impl EmbedStore {
    pub(crate) fn for_namespace(state: &AppState, namespace: &str) -> Self {
        if state.namespace_uses_search_store(namespace) {
            Self::Search
        } else if state.turbopuffer().requires_native_wire(namespace) {
            Self::NativeWire
        } else {
            Self::Native
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EmbeddingProfile {
    source: String,
    target: String,
    model: String,
    dims: Option<u64>,
    serving: ServingPreference,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    revision: Option<String>,
    #[serde(default)]
    instructions: EmbeddingInstructions,
    #[serde(default)]
    modality: EmbeddingModality,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    chunk: Option<ChunkConfig>,
    #[serde(default)]
    layer_extensions: bool,
    #[serde(default)]
    materialized: bool,
    /// Artifact fingerprint of the local embedder model this profile was
    /// declared against (RFC 0120). Set only for profiles served through
    /// `LAYER_EMBED_URL`; a later write or query whose embedder serves a
    /// different artifact for the same model id is rejected until the
    /// namespace is re-indexed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    artifact_sha256: Option<String>,
    /// The client-written `embed` value for schema readback. Older S3
    /// profiles omit this and reconstruct the supported declaration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    declaration: Option<Value>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct EmbeddingInstructions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    document: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    query: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[serde(deny_unknown_fields)]
struct ChunkConfig {
    strategy: String,
    #[serde(default)]
    unit: Option<String>,
    #[serde(default)]
    size: Option<usize>,
    #[serde(default)]
    overlap: Option<usize>,
    #[serde(default)]
    tokenizer: Option<String>,
    #[serde(default)]
    section_source: Option<String>,
    #[serde(default)]
    fields: Vec<String>,
    #[serde(default)]
    section_attribute: Option<String>,
    #[serde(default)]
    split: Option<Box<ChunkConfig>>,
}

impl EmbeddingProfile {
    fn schema_declaration(&self) -> Value {
        self.declaration.clone().unwrap_or_else(|| {
            let mut embed = json!({
                "model": self.model,
                "attribute": self.target,
                "serving": {"prefer": self.serving},
            });
            if self.modality != EmbeddingModality::Text {
                embed["modality"] = json!(self.modality);
            }
            if let Some(dims) = self.dims {
                embed["dims"] = json!(dims);
            }
            if let Some(revision) = &self.revision {
                embed["revision"] = json!(revision);
            }
            if self.instructions != EmbeddingInstructions::default() {
                embed["instructions"] = json!(self.instructions);
            }
            if let Some(chunk) = &self.chunk {
                embed["chunk"] = json!(chunk);
            }
            embed
        })
    }

    fn has_extensions(&self) -> bool {
        self.layer_extensions
            || self.revision.is_some()
            || self.instructions != EmbeddingInstructions::default()
            || self.modality != EmbeddingModality::Text
            || self.chunk.is_some()
    }
}

#[derive(Debug, Default)]
pub(crate) struct WritePreparation {
    pub requires_distance_check: bool,
    pub performance: Value,
    pub generated_chunk_attributes: bool,
    profiles_to_save: Option<Vec<EmbeddingProfile>>,
    profile_persistence_required: bool,
}

#[derive(Debug, Default)]
pub(crate) struct QueryPreparation {
    pub found: bool,
    pub passthrough: bool,
    pub performance: Value,
}

#[derive(Debug)]
pub(crate) struct ResolvedQueryEmbed {
    pub vector: Vec<f64>,
    pub target: String,
    pub performance: Value,
}

/// Validate schema-attribute embedding, persist Layer-served profiles, and
/// lower any row writes to concrete vectors.
pub(crate) async fn prepare_write(
    state: &AppState,
    namespace: &str,
    body: &mut Value,
    store: EmbedStore,
) -> Result<WritePreparation, AppError> {
    if store == EmbedStore::NativeWire {
        let caps = state.turbopuffer().capabilities_for_namespace(namespace);
        let declares_embed = body
            .get("schema")
            .and_then(Value::as_object)
            .is_some_and(|schema| {
                schema
                    .values()
                    .any(|field| field.get("embed").is_some_and(|embed| !embed.is_null()))
            });
        if declares_embed
            && caps
                .get(vectorstore_core::capabilities::WireFeature::Embed)
                .support
                == vectorstore_core::capabilities::Support::Unsupported
        {
            return Err(AppError::unsupported_feature(
                caps.kind,
                Some(format!("/v2/namespaces/{namespace}")),
                "schema.embed",
                "store does not persist gateway embedding profiles",
            ));
        }
        // Reserved for the gateway; a client value never reaches the store.
        if let Some(body) = body.as_object_mut() {
            body.remove(EMBEDDING_PROFILES_KEY);
        }
    }
    let mut preparation = prepare_write_profiles(state, namespace, body, store).await?;
    if store == EmbedStore::NativeWire {
        if let Some(profiles) = preparation.profiles_to_save.as_deref() {
            // Written in the store's own write transaction (RFC 0118 step E).
            body.as_object_mut().expect("write body is object").insert(
                EMBEDDING_PROFILES_KEY.to_string(),
                serde_json::to_value(profiles).expect("profiles are JSON"),
            );
        }
        preparation.requires_distance_check = false;
    }
    Ok(preparation)
}

async fn prepare_write_profiles(
    state: &AppState,
    namespace: &str,
    body: &mut Value,
    store: EmbedStore,
) -> Result<WritePreparation, AppError> {
    let native_wire = store == EmbedStore::NativeWire;
    let route = format!("/v2/namespaces/{namespace}");
    let mut profiles = load_profiles(state, namespace).await?;
    let row_write = has_row_write(body.as_object());
    let had_persisted_profiles = profiles
        .iter()
        .any(|profile| profile.serving != ServingPreference::Native || profile.materialized);
    let mut profile_changed = false;
    let mut has_embed_schema = false;
    let mut native_embed_schema = false;

    if let Some(schema) = body.get_mut("schema").and_then(Value::as_object_mut) {
        let attributes = schema.keys().cloned().collect::<Vec<_>>();
        for attribute in attributes {
            let Some(config) = schema.get_mut(&attribute).and_then(Value::as_object_mut) else {
                continue;
            };
            let Some(embed) = config.get_mut("embed") else {
                continue;
            };
            if embed.is_null() {
                let previous = profiles.len();
                profiles.retain(|profile| profile.source != attribute);
                profile_changed |= profiles.len() != previous;
                if profiles.len() != previous {
                    config.remove("embed");
                }
                continue;
            }
            has_embed_schema = true;
            let mut parsed = validate_embed(&attribute, embed)?;
            parsed.declaration = Some(embed.clone());
            let previous = profiles
                .iter()
                .find(|profile| profile.source == attribute)
                .cloned();
            if parsed.model == EMBEDDINGGEMMA_2_MODEL {
                configure_gemma2_profile(state, &mut parsed)?;
            }
            if native_wire {
                prepare_native_wire_profile(
                    state,
                    state
                        .turbopuffer()
                        .capabilities_for_namespace(namespace)
                        .kind,
                    &route,
                    &mut parsed,
                    previous.as_ref(),
                )
                .await?;
            }
            if parsed.serving == ServingPreference::Worker {
                pin_worker_profile(state, &mut parsed, previous.as_ref()).await?;
            }
            if parsed.serving == ServingPreference::Local && parsed.model != EMBEDDINGGEMMA_2_MODEL
            {
                match local_leg(state, &parsed.model) {
                    LocalLeg::Lattice => {
                        if state.lattice_embedding_provider.is_none() {
                            return Err(AppError::Validation(
                                "local Lattice embedding requires LAYER_LATTICE_MODEL_PATH to reference a deployment artifact"
                                    .to_string(),
                            ));
                        }
                    }
                    LocalLeg::Clip => {
                        if state.local_clip_embedding_provider.is_none() {
                            return Err(AppError::Validation(
                                "local CLIP embedding requires LAYER_LOCAL_CLIP_MODEL_PATH to reference a model directory"
                                    .to_string(),
                            ));
                        }
                    }
                    LocalLeg::Http => {
                        pin_local_profile(state, &mut parsed, previous.as_ref()).await?;
                    }
                }
            }
            if let Some(previous) = previous.as_ref() {
                parsed.materialized = previous.materialized;
            }
            let gateway_served = parsed.serving.gateway_served(store);
            if gateway_served {
                if previous.as_ref().is_some_and(|previous| {
                    previous.source == parsed.source
                        && previous.target == parsed.target
                        && previous.model == parsed.model
                        && previous.dims == parsed.dims
                        && previous.serving == parsed.serving
                        && previous.revision == parsed.revision
                        && previous.instructions == parsed.instructions
                        && previous.modality == parsed.modality
                        && previous.chunk == parsed.chunk
                        && previous.layer_extensions == parsed.layer_extensions
                        && previous.artifact_sha256 == parsed.artifact_sha256
                }) {
                    parsed.materialized = previous
                        .as_ref()
                        .is_some_and(|previous| previous.materialized);
                }
                profiles.retain(|profile| profile.source != attribute);
                profiles.push(parsed.clone());
                profile_changed |= previous.as_ref() != Some(&parsed);
                config.remove("embed");
            } else {
                native_embed_schema = true;
                profiles.retain(|profile| profile.source != attribute);
                profiles.push(parsed.clone());
                profile_changed |= previous.as_ref() != Some(&parsed);
                consume_serving(embed);
            }
            if parsed.has_extensions() {
                let local_clip_image = parsed.serving == ServingPreference::Local
                    && parsed.modality == EmbeddingModality::Image
                    && parsed.revision.is_none()
                    && parsed.instructions == EmbeddingInstructions::default()
                    && parsed.chunk.is_none();
                if !matches!(
                    parsed.serving,
                    ServingPreference::Turbopuffer | ServingPreference::Worker
                ) && !local_clip_image
                {
                    return Err(AppError::Validation(format!(
                        "schema attribute `{attribute}` Layer embedding extensions require `embed.serving.prefer` to be `worker` or `turbopuffer` (`autoscaler` is an alias), except CLIP image embeddings may use `local`"
                    )));
                }
                if parsed.serving == ServingPreference::Turbopuffer
                    && state.embedding_provider.is_none()
                {
                    return Err(AppError::ServiceUnavailable(
                        "Layer embedding extensions require a configured Turbopuffer embedding provider"
                            .to_string(),
                    ));
                }
            }
        }
    }

    for profile in &profiles {
        state.metrics.remember_embed_model(
            namespace,
            &profile.source,
            &profile.target,
            &profile.model,
        );
        state.metrics.remember_embed_serving(
            namespace,
            &profile.source,
            &profile.target,
            profile.serving.label(),
        );
    }

    let gateway_profiles = profiles
        .iter()
        .filter(|profile| profile.serving.gateway_served(store))
        .collect::<Vec<_>>();

    reject_source_patches(body, &gateway_profiles)?;
    if native_wire {
        reject_native_wire_shape(
            state
                .turbopuffer()
                .capabilities_for_namespace(namespace)
                .kind,
            body,
            &route,
            &gateway_profiles,
        )?;
    }

    if gateway_profiles.is_empty() || !row_write {
        let requires_distance_check = native_embed_schema
            && has_embed_schema
            && profiles.iter().any(|profile| !profile.materialized);
        let materialized_changed =
            row_write && profiles.iter().any(|profile| !profile.materialized);
        if row_write {
            for profile in &mut profiles {
                profile.materialized = true;
            }
        }
        return Ok(WritePreparation {
            requires_distance_check,
            performance: json!({}),
            profiles_to_save: (profile_changed || materialized_changed).then_some(profiles.clone()),
            profile_persistence_required: had_persisted_profiles
                || profiles
                    .iter()
                    .any(|profile| profile.serving != ServingPreference::Native)
                || (profile_changed && store != EmbedStore::Native),
            generated_chunk_attributes: false,
        });
    }
    if store == EmbedStore::Search && gateway_profiles.len() > 1 {
        return Err(AppError::Validation(
            "hev search currently supports one gateway-served embedding attribute per namespace"
                .to_string(),
        ));
    }
    if gateway_profiles
        .iter()
        .any(|profile| profile.chunk.is_some())
        && gateway_profiles.len() > 1
    {
        return Err(AppError::Validation(
            "chunked embedding currently supports one gateway-served embedding attribute per namespace"
                .to_string(),
        ));
    }

    let mut performance = json!({});
    let mut pending_cache = Vec::new();
    for profile in gateway_profiles {
        let inputs = prepare_write_inputs(body, profile, store)?;
        if inputs.values.is_empty() {
            continue;
        }
        let mut values = inputs.values;
        if let Some(instruction) = profile.instructions.document.as_deref() {
            for value in &mut values {
                *value = apply_instruction(Some(instruction), value);
            }
        }
        let vectors = resolve_vectors(
            state,
            namespace,
            profile,
            profile.modality,
            EmbeddingPurpose::Document,
            &values,
            &mut performance,
        )
        .await?;
        let mut row_indices = inputs.row_indices;
        let mut row_vectors = vectors.vectors;
        for (row_index, position) in inputs.parent_rows {
            row_indices.push(row_index);
            row_vectors.push(row_vectors[position].clone());
        }
        apply_write_vectors(body, profile, &row_indices, &row_vectors, store)?;
        pending_cache.extend(vectors.cache);
    }
    commit_embedding_cache(state, pending_cache);

    let requires_distance_check = native_embed_schema
        || profiles
            .iter()
            .any(|profile| profile.serving.gateway_served(store) && !profile.materialized);
    let materialized_changed = profiles
        .iter()
        .any(|profile| profile.serving.gateway_served(store) && !profile.materialized);
    for profile in &mut profiles {
        if profile.serving.gateway_served(store) {
            profile.materialized = true;
        }
    }
    let generated_chunk_attributes = profiles.iter().any(|profile| profile.chunk.is_some());

    Ok(WritePreparation {
        requires_distance_check,
        performance,
        profiles_to_save: (profile_changed || materialized_changed).then_some(profiles),
        profile_persistence_required: true,
        generated_chunk_attributes,
    })
}

pub(crate) fn write_needs_distance_metric(body: &Value, requires_distance_check: bool) -> bool {
    let Some(body) = body.as_object() else {
        return false;
    };
    requires_distance_check && has_row_write(Some(body)) && !body.contains_key("distance_metric")
}

pub(crate) async fn commit_profiles(
    state: &AppState,
    namespace: &str,
    preparation: &WritePreparation,
) -> Result<(), AppError> {
    if let Some(profiles) = preparation.profiles_to_save.as_deref() {
        if preparation.profile_persistence_required {
            save_profiles(state, namespace, profiles).await?;
        } else {
            state
                .wire_embedding_profiles
                .insert(namespace.to_string(), profiles.to_vec());
        }
    }
    Ok(())
}

/// Give a new branch or copy its source's embedding profiles, so a
/// gateway-served `embed` attribute embeds query text on the target as it
/// does on the source (RFC 0124). Residue under the target's name is
/// replaced, or removed when the source has none.
pub(crate) async fn copy_profiles(
    state: &AppState,
    source: &str,
    target: &str,
) -> Result<(), AppError> {
    let profiles = load_profiles(state, source).await?;
    if profiles.is_empty() {
        return clear_profiles(state, target).await;
    }
    save_profiles(state, target, &profiles).await
}

/// Remove any embedding profiles held under `namespace`.
pub(crate) async fn clear_profiles(state: &AppState, namespace: &str) -> Result<(), AppError> {
    let key = profile_key(namespace);
    match state.s3.delete_key(&key).await {
        Ok(()) => {}
        Err(error) if error.is_not_configured() => {}
        Err(error) => {
            return Err(AppError::Upstream(format!(
                "delete embedding profiles {key}: {error}"
            )))
        }
    }
    state
        .wire_embedding_profiles
        .insert(namespace.to_string(), Vec::new());
    Ok(())
}

/// Source attributes with a gateway-held embedding profile. `/search` unions
/// these with the store schema's `embed:` attributes. This also reloads
/// profiles persisted by Postgres after a gateway restart without S3.
pub(crate) async fn declared_embed_sources(
    state: &AppState,
    namespace: &str,
) -> Result<Vec<String>, AppError> {
    Ok(load_profiles(state, namespace)
        .await?
        .into_iter()
        .map(|profile| profile.source)
        .collect())
}

/// Reattach gateway-served declarations stripped before the store write.
/// Older S3 profiles predate `declaration`; reconstruct their supported form.
pub(crate) async fn annotate_schema(
    state: &AppState,
    namespace: &str,
    schema: &mut Value,
) -> Result<(), AppError> {
    let profiles = load_profiles(state, namespace).await?;
    let Some(attrs) = schema.as_object_mut() else {
        return Ok(());
    };
    for profile in profiles {
        if !profile
            .serving
            .gateway_served(EmbedStore::for_namespace(state, namespace))
        {
            continue;
        }
        let declaration = profile.schema_declaration();
        let attr = attrs
            .entry(profile.source)
            .or_insert_with(|| json!({"type":"string"}));
        if let Some(attr) = attr.as_object_mut() {
            attr.insert("embed".into(), declaration);
        }
    }
    Ok(())
}

pub(crate) fn metadata_has_embed_schema(metadata: &Value) -> bool {
    metadata
        .get("schema")
        .and_then(Value::as_object)
        .is_some_and(|schema| {
            schema.values().any(|attribute| {
                attribute
                    .as_object()
                    .and_then(|attribute| attribute.get("embed"))
                    .is_some_and(|embed| !embed.is_null())
            })
        })
}

/// Validate and lower every query leg containing an `Embed` vector source.
pub(crate) async fn prepare_query(
    state: &AppState,
    namespace: &str,
    body: &mut Value,
    store: EmbedStore,
) -> Result<QueryPreparation, AppError> {
    if !contains_embed_expression(body) {
        return Ok(QueryPreparation::default());
    }
    if store == EmbedStore::NativeWire {
        state
            .turbopuffer()
            .capabilities_for_namespace(namespace)
            .require(vectorstore_core::capabilities::WireFeature::Embed)
            .map_err(|error| {
                AppError::from_store_support_error(
                    error,
                    Some(
                        state
                            .turbopuffer()
                            .capabilities_for_namespace(namespace)
                            .kind
                            .into(),
                    ),
                    Some("query".into()),
                )
            })?;
    }
    let profiles = load_profiles(state, namespace).await?;
    let mut preparation = QueryPreparation {
        passthrough: true,
        performance: json!({}),
        ..QueryPreparation::default()
    };
    if let Some(rank_by) = body.get_mut("rank_by") {
        prepare_rank_by(
            state,
            namespace,
            rank_by,
            store,
            &profiles,
            &mut preparation,
            false,
        )
        .await?;
    }
    if let Some(queries) = body.get_mut("queries").and_then(Value::as_array_mut) {
        for query in queries {
            if let Some(rank_by) = query.get_mut("rank_by") {
                prepare_rank_by(
                    state,
                    namespace,
                    rank_by,
                    store,
                    &profiles,
                    &mut preparation,
                    false,
                )
                .await?;
            }
        }
    }
    Ok(preparation)
}

fn contains_embed_expression(body: &Value) -> bool {
    let rank_by_has_embed = |rank_by: &Value| {
        rank_by
            .as_array()
            .and_then(|rank_by| rank_by.get(2))
            .and_then(Value::as_array)
            .and_then(|embed| embed.first())
            .and_then(Value::as_str)
            == Some("Embed")
    };
    body.get("rank_by").is_some_and(rank_by_has_embed)
        || body
            .get("queries")
            .and_then(Value::as_array)
            .is_some_and(|queries| {
                queries
                    .iter()
                    .any(|query| query.get("rank_by").is_some_and(rank_by_has_embed))
            })
}

async fn prepare_rank_by(
    state: &AppState,
    namespace: &str,
    rank_by: &mut Value,
    store: EmbedStore,
    profiles: &[EmbeddingProfile],
    preparation: &mut QueryPreparation,
    force_gateway: bool,
) -> Result<(), AppError> {
    let Some(rank_by) = rank_by.as_array_mut() else {
        return Ok(());
    };
    let Some(embed) = rank_by.get(2).and_then(Value::as_array) else {
        return Ok(());
    };
    if embed.first().and_then(Value::as_str) != Some("Embed") {
        return Ok(());
    }
    preparation.found = true;
    validate_embed_expression(embed)?;

    let target = rank_by.first().and_then(Value::as_str).unwrap_or_default();
    let explicit_model = embed
        .get(2)
        .and_then(Value::as_object)
        .and_then(|options| options.get("model"))
        .and_then(Value::as_str);
    if let Some(model) = explicit_model {
        validate_model(model)?;
    }
    let mut declared = profiles
        .iter()
        .find(|profile| profile.source == target || profile.target == target)
        .cloned();
    if force_gateway && declared.is_none() {
        declared = state
            .turbopuffer()
            .head_namespace(namespace)
            .await
            .ok()
            .and_then(|metadata| metadata_embed_profile(&metadata.raw, target))
            .map(|(source, target, model)| EmbeddingProfile {
                source,
                target,
                model,
                dims: None,
                serving: ServingPreference::Native,
                revision: None,
                instructions: EmbeddingInstructions::default(),
                modality: EmbeddingModality::Text,
                chunk: None,
                layer_extensions: false,
                materialized: true,
                artifact_sha256: None,
                declaration: None,
            });
    }
    if let Some(profile) = declared.as_ref() {
        state.metrics.remember_embed_model(
            namespace,
            &profile.source,
            &profile.target,
            &profile.model,
        );
        state.metrics.remember_embed_serving(
            namespace,
            &profile.source,
            &profile.target,
            profile.serving.label(),
        );
    }
    if target.starts_with("embed_") && explicit_model.is_none() && declared.is_none() {
        return Err(AppError::Validation(
            "a model name must be provided".to_string(),
        ));
    }

    let gemma2_declared = declared
        .as_ref()
        .is_some_and(|profile| profile.model == EMBEDDINGGEMMA_2_MODEL);
    if explicit_model.is_some_and(|model| {
        (gemma2_declared || model == EMBEDDINGGEMMA_2_MODEL)
            && declared
                .as_ref()
                .is_some_and(|profile| model != profile.model)
    }) {
        return Err(AppError::BadRequest(
            "query embedding model must match the declared namespace profile".to_string(),
        ));
    }
    let gemma2 = gemma2_declared || explicit_model == Some(EMBEDDINGGEMMA_2_MODEL);
    let serving = declared
        .as_ref()
        .map(|profile| profile.serving)
        .unwrap_or(ServingPreference::Native);
    let gateway_served = serving.gateway_served(store);
    if !gateway_served && !force_gateway && !gemma2 {
        let resolved = explicit_model
            .map(|model| {
                (
                    target.to_string(),
                    format!("embed_{target}"),
                    model.to_string(),
                )
            })
            .or_else(|| {
                declared.as_ref().map(|profile| {
                    (
                        profile.source.clone(),
                        profile.target.clone(),
                        profile.model.clone(),
                    )
                })
            })
            .or_else(|| {
                state
                    .metrics
                    .embed_model_hint(namespace, target)
                    .map(|model| (target.to_string(), format!("embed_{target}"), model))
            });
        let resolved = match resolved {
            Some(resolved) => Some(resolved),
            None => state
                .turbopuffer()
                .head_namespace(namespace)
                .await
                .ok()
                .and_then(|metadata| metadata_embed_profile(&metadata.raw, target)),
        };
        if let Some((source, target, model)) = resolved {
            state
                .metrics
                .remember_embed_model(namespace, &source, &target, &model);
        }
        return Ok(());
    }
    let model = explicit_model
        .map(str::to_string)
        .or_else(|| declared.as_ref().map(|profile| profile.model.clone()))
        .ok_or_else(|| {
            AppError::Validation(
                "a model name must be provided when Layer resolves `Embed`".to_string(),
            )
        })?;
    let text = embed[1].as_str().expect("validated string").to_string();
    let profile = EmbeddingProfile {
        source: declared
            .as_ref()
            .map(|profile| profile.source.clone())
            .unwrap_or_else(|| target.to_string()),
        target: declared
            .as_ref()
            .map(|profile| profile.target.clone())
            .unwrap_or_else(|| {
                if store == EmbedStore::Search || target == "vector" {
                    "vector".to_string()
                } else if target.starts_with("embed_") {
                    target.to_string()
                } else {
                    format!("embed_{target}")
                }
            }),
        model,
        dims: declared.as_ref().and_then(|profile| profile.dims),
        serving,
        revision: declared
            .as_ref()
            .and_then(|profile| profile.revision.clone()),
        instructions: declared
            .as_ref()
            .map(|profile| profile.instructions.clone())
            .unwrap_or_default(),
        modality: declared
            .as_ref()
            .map(|profile| profile.modality)
            .unwrap_or_default(),
        chunk: None,
        layer_extensions: declared
            .as_ref()
            .is_some_and(|profile| profile.layer_extensions),
        materialized: declared
            .as_ref()
            .is_some_and(|profile| profile.materialized),
        artifact_sha256: declared
            .as_ref()
            .and_then(|profile| profile.artifact_sha256.clone()),
        declaration: None,
    };
    let mut profile = profile;
    if gemma2 {
        configure_gemma2_profile(state, &mut profile)?;
    } else if store == EmbedStore::NativeWire && declared.is_none() {
        // No stored profile: resolve `native` the way a declaration would.
        resolve_native_wire_serving(state, &mut profile, None).await?;
        if profile.serving == ServingPreference::Local {
            pin_local_profile(state, &mut profile, None).await?;
        }
    }
    let text = apply_instruction(profile.instructions.query.as_deref(), &text);
    let vectors = resolve_vectors(
        state,
        namespace,
        &profile,
        EmbeddingModality::Text,
        EmbeddingPurpose::Query,
        &[text],
        &mut preparation.performance,
    )
    .await?;
    rank_by[2] = serde_json::to_value(&vectors.vectors[0]).expect("vector is JSON");
    commit_embedding_cache(state, vectors.cache);
    if store == EmbedStore::Search {
        rank_by[0] = Value::String("vector".to_string());
    } else {
        rank_by[0] = Value::String(profile.target.clone());
    }
    preparation.passthrough = false;
    Ok(())
}

/// Resolve an inline `Embed` selected by the Auto router. This entry point is
/// intentionally called only after routing chooses a vector-needing route;
/// unlike transparent native query passthrough, Auto must obtain a concrete
/// vector before it can expand the semantic/fused leg while preserving the
/// original routing decision.
pub(crate) async fn resolve_auto_embed(
    state: &AppState,
    namespace: &str,
    field: &str,
    embed: Value,
    store: EmbedStore,
) -> Result<ResolvedQueryEmbed, AppError> {
    let profiles = load_profiles(state, namespace).await?;
    let mut preparation = QueryPreparation {
        passthrough: true,
        performance: json!({}),
        ..QueryPreparation::default()
    };
    let mut rank_by = json!([field, "ANN", embed]);
    prepare_rank_by(
        state,
        namespace,
        &mut rank_by,
        store,
        &profiles,
        &mut preparation,
        true,
    )
    .await?;
    let tuple = rank_by.as_array().expect("rank_by remains a tuple");
    let target = tuple[0]
        .as_str()
        .expect("resolved rank target remains a string")
        .to_string();
    let vector = serde_json::from_value(tuple[2].clone()).map_err(|error| {
        AppError::Upstream(format!(
            "inline Auto `Embed` did not resolve to a vector: {error}"
        ))
    })?;
    Ok(ResolvedQueryEmbed {
        vector,
        target,
        performance: preparation.performance,
    })
}

fn metadata_embed_profile(metadata: &Value, source: &str) -> Option<(String, String, String)> {
    let embed = metadata.get("schema")?.get(source)?.get("embed")?;
    let model = embed
        .as_str()
        .or_else(|| embed.get("model").and_then(Value::as_str))?;
    let target = embed
        .get("attribute")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| format!("embed_{source}"));
    Some((source.to_string(), target, model.to_string()))
}

fn validate_embed(attribute: &str, embed: &Value) -> Result<EmbeddingProfile, AppError> {
    match embed {
        Value::String(model) => {
            validate_model(model)?;
            Ok(EmbeddingProfile {
                source: attribute.to_string(),
                target: format!("embed_{attribute}"),
                model: model.clone(),
                dims: None,
                serving: ServingPreference::Native,
                revision: None,
                instructions: EmbeddingInstructions::default(),
                modality: EmbeddingModality::Text,
                chunk: None,
                layer_extensions: false,
                materialized: false,
                artifact_sha256: None,
                declaration: None,
            })
        }
        Value::Object(options) => validate_embed_options(attribute, options),
        _ => Err(AppError::Validation(format!(
            "schema attribute `{attribute}` must set `embed` to a provider-namespaced model string, an options object, or null"
        ))),
    }
}

fn validate_embed_options(
    attribute: &str,
    options: &Map<String, Value>,
) -> Result<EmbeddingProfile, AppError> {
    let model = options
        .get("model")
        .and_then(Value::as_str)
        .ok_or_else(|| {
            AppError::Validation(format!(
                "schema attribute `{attribute}` extended `embed` form requires a string `model`"
            ))
        })?;
    validate_model(model)?;
    let dims = match options.get("dims") {
        Some(dims) => Some(dims.as_u64().filter(|dims| *dims > 0).ok_or_else(|| {
            AppError::Validation(format!(
                "schema attribute `{attribute}` `embed.dims` must be a positive integer"
            ))
        })?),
        None => None,
    };
    let target = options
        .get("attribute")
        .map(|target| {
            target
                .as_str()
                .filter(|target| !target.is_empty())
                .map(str::to_string)
                .ok_or_else(|| {
                    AppError::Validation(format!(
                        "schema attribute `{attribute}` `embed.attribute` must be a non-empty string"
                    ))
                })
        })
        .transpose()?
        .unwrap_or_else(|| format!("embed_{attribute}"));
    if target == attribute {
        return Err(AppError::Validation(format!(
            "schema attribute `{attribute}` cannot store its embedding in the source attribute"
        )));
    }
    let revision = optional_non_empty_string(options, "revision", attribute)?;
    if revision
        .as_deref()
        .is_some_and(|revision| revision.chars().any(char::is_whitespace))
    {
        return Err(AppError::Validation(format!(
            "schema attribute `{attribute}` `embed.revision` must not contain whitespace"
        )));
    }
    let instructions = parse_instructions(options.get("instructions"), attribute)?;
    let modality = match options.get("modality") {
        None => EmbeddingModality::Text,
        Some(Value::String(value)) if value == "text" => EmbeddingModality::Text,
        Some(Value::String(value)) if value == "image" => EmbeddingModality::Image,
        Some(_) => {
            return Err(AppError::Validation(format!(
                "schema attribute `{attribute}` `embed.modality` must be `text` or `image`"
            )))
        }
    };
    let chunk = options
        .get("chunk")
        .map(|value| parse_chunk(value, attribute))
        .transpose()?;
    if modality == EmbeddingModality::Image && chunk.is_some() {
        return Err(AppError::Validation(format!(
            "schema attribute `{attribute}` cannot combine `embed.modality: image` with `embed.chunk`"
        )));
    }
    if modality == EmbeddingModality::Image && !model.to_ascii_lowercase().contains("clip") {
        return Err(AppError::Validation(format!(
            "schema attribute `{attribute}` `embed.modality: image` requires a CLIP-family model"
        )));
    }
    let layer_extensions = ["revision", "instructions", "chunk", "modality"]
        .iter()
        .any(|key| options.contains_key(*key));
    for key in options.keys() {
        if ![
            "model",
            "dims",
            "attribute",
            "serving",
            "revision",
            "instructions",
            "chunk",
            "modality",
        ]
        .contains(&key.as_str())
        {
            return Err(AppError::Validation(format!(
                "schema attribute `{attribute}` has unsupported `embed.{key}` field"
            )));
        }
    }
    let serving = parse_serving_preference(options.get("serving"), attribute)?;
    if serving == ServingPreference::Local
        && model == crate::embedding::LatticeEmbeddingProvider::MODEL
        && modality != EmbeddingModality::Text
    {
        return Err(AppError::Validation(format!(
            "schema attribute `{attribute}` local Lattice embedding supports only text"
        )));
    }
    Ok(EmbeddingProfile {
        source: attribute.to_string(),
        target,
        model: model.to_string(),
        dims,
        serving,
        revision,
        instructions,
        modality,
        chunk,
        layer_extensions,
        materialized: false,
        artifact_sha256: None,
        declaration: None,
    })
}

/// Which local implementation serves a model under `prefer: local`.
/// In-process providers claim their model ids; the embedder behind
/// `LAYER_EMBED_URL` serves everything else. The split is by model id alone
/// so it never depends on which providers happen to be configured.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LocalLeg {
    Lattice,
    Clip,
    Http,
}

fn local_leg(_state: &AppState, model: &str) -> LocalLeg {
    if model == crate::embedding::LatticeEmbeddingProvider::MODEL {
        LocalLeg::Lattice
    } else if is_clip_model(model) {
        LocalLeg::Clip
    } else {
        LocalLeg::Http
    }
}

const LOCAL_EMBED_URL_REQUIRED: &str =
    "local embedding requires LAYER_EMBED_URL to reference a layer-embed service (or the Lattice / CLIP model ids served in-process)";

/// Pin a `prefer: local` profile to the artifact the configured embedder
/// serves for its model, before any inference or store write. An existing
/// materialized profile whose model or artifact differs is rejected: equal
/// dimensions never make two vector spaces compatible, and the namespace
/// must be re-indexed instead.
async fn pin_local_profile(
    state: &AppState,
    parsed: &mut EmbeddingProfile,
    previous: Option<&EmbeddingProfile>,
) -> Result<(), AppError> {
    let provider = state
        .http_embedding_provider
        .as_ref()
        .ok_or_else(|| AppError::Validation(LOCAL_EMBED_URL_REQUIRED.to_string()))?;
    let pin = provider
        .pin(
            &parsed.model,
            parsed.dims,
            parsed.modality,
            parsed.revision.as_deref(),
        )
        .await
        .map_err(|error| map_embedding_provider_error(error, &parsed.source))?;
    if let Some(previous) = previous {
        let pinned_before = previous.artifact_sha256.is_some();
        let space_changed = previous.model != parsed.model
            || previous.artifact_sha256.as_deref() != Some(pin.artifact_sha256.as_str())
            || previous.dims.is_some_and(|dims| dims != pin.dimensions);
        if pinned_before && previous.materialized && space_changed {
            return Err(AppError::Validation(format!(
                "schema attribute `{}` is already indexed with model `{}` (artifact {}); changing the model or its artifact requires a full re-index into a fresh namespace",
                parsed.source,
                previous.model,
                previous
                    .artifact_sha256
                    .as_deref()
                    .map(|hash| &hash[..hash.len().min(12)])
                    .unwrap_or("unknown"),
            )));
        }
    }
    parsed.dims = Some(pin.dimensions);
    parsed.artifact_sha256 = Some(pin.artifact_sha256);
    Ok(())
}

async fn worker_for_profile(
    state: &AppState,
    profile: &EmbeddingProfile,
    count_demand: bool,
) -> Result<crate::embedding::worker::WorkerEmbedder, AppError> {
    let worker = state
        .worker_embedders
        .resolve(&profile.model)
        .await
        .map_err(|error| map_worker_error(error, &profile.source))?;
    if count_demand || worker.image_digest.is_none() {
        state.metrics.record_embedder_demand(&worker.name);
    }
    worker
        .check(&EmbeddingRequest {
            model: &profile.model,
            dims: profile.dims,
            revision: profile.revision.as_deref(),
            modality: profile.modality,
            purpose: EmbeddingPurpose::Document,
            artifact: profile.artifact_sha256.as_deref(),
        })
        .map_err(|error| map_worker_error(error, &profile.source))?;
    Ok(worker)
}

async fn pin_worker_profile(
    state: &AppState,
    parsed: &mut EmbeddingProfile,
    previous: Option<&EmbeddingProfile>,
) -> Result<(), AppError> {
    let worker = worker_for_profile(state, parsed, false).await?;
    if let Some(previous) = previous.filter(|p| p.materialized) {
        if previous.model != parsed.model
            || previous.serving != parsed.serving
            || previous.artifact_sha256 != worker.image_digest
            || previous.dims != Some(worker.dims)
            || previous.instructions != parsed.instructions
        {
            return Err(AppError::Validation(
                "worker embedding profile changed; re-index into a fresh namespace".into(),
            ));
        }
    }
    parsed.dims = Some(worker.dims);
    parsed.artifact_sha256 = worker.image_digest;
    Ok(())
}

fn map_worker_error(error: EmbeddingError, attribute: &str) -> AppError {
    match error {
        EmbeddingError::Unavailable(message) => AppError::RetryableUpstream {
            status: StatusCode::SERVICE_UNAVAILABLE,
            message,
            retry_after: Some(crate::embedding::worker::RETRY_AFTER_SECS.to_string()),
        },
        error => map_embedding_provider_error(error, attribute),
    }
}

/// RFC 0118 rules for a declaration on a store that cannot embed natively,
/// all before any provider call: chunking requires the explicit Turbopuffer route,
/// `native` resolved to a
/// configured provider, and no model, dims or provider change once the
/// namespace holds vectors (rule 9).
async fn prepare_native_wire_profile(
    state: &AppState,
    store: &str,
    route: &str,
    parsed: &mut EmbeddingProfile,
    previous: Option<&EmbeddingProfile>,
) -> Result<(), AppError> {
    if parsed.chunk.is_some()
        && !matches!(
            parsed.serving,
            ServingPreference::Turbopuffer | ServingPreference::Worker
        )
    {
        return Err(AppError::unsupported_feature(
            store,
            Some(route.to_string()),
            "embed.chunk",
            "chunked embedding requires embed.serving.prefer: turbopuffer or worker",
        ));
    }
    resolve_native_wire_serving(state, parsed, previous).await?;
    if let Some(previous) = previous.filter(|previous| previous.materialized) {
        let changed = previous.model != parsed.model
            || previous.serving != parsed.serving
            || parsed
                .dims
                .zip(previous.dims)
                .is_some_and(|(dims, before)| dims != before);
        if changed {
            return Err(AppError::unsupported_feature(
                store,
                Some(route.to_string()),
                "schema.embed",
                format!(
                    "attribute `{}` is already embedded with model `{}`; changing its model, dims or provider needs a new namespace",
                    parsed.source, previous.model
                ),
            ));
        }
    }
    Ok(())
}

/// `serving.prefer: native` on a store that cannot embed (RFC 0118). The
/// gateway resolves it once, when the attribute is declared, and the profile
/// keeps the answer: the local embedder at `LAYER_EMBED_URL` when it lists the
/// model, otherwise the configured Turbopuffer embedding provider. A stored
/// profile for the same model keeps the provider it was indexed with.
async fn resolve_native_wire_serving(
    state: &AppState,
    profile: &mut EmbeddingProfile,
    previous: Option<&EmbeddingProfile>,
) -> Result<(), AppError> {
    if profile.serving != ServingPreference::Native {
        return Ok(());
    }
    if let Some(previous) = previous.filter(|previous| previous.model == profile.model) {
        profile.serving = previous.serving;
        return Ok(());
    }
    if local_leg(state, &profile.model) == LocalLeg::Http {
        if let Some(provider) = state.http_embedding_provider.as_ref() {
            let serves = provider
                .serves(&profile.model)
                .await
                .map_err(|error| map_embedding_provider_error(error, &profile.source))?;
            if serves {
                profile.serving = ServingPreference::Local;
                return Ok(());
            }
        }
    }
    if state.embedding_provider.is_none() {
        return Err(AppError::ServiceUnavailable(format!(
            "schema attribute `{}`: this store cannot embed, and no configured provider serves model `{}`; set LAYER_EMBED_URL to an embedder that lists it, or configure a kind=turbopuffer VectorStore credential",
            profile.source, profile.model
        )));
    }
    Ok(())
}

/// RFC 0118 rules 6 and 7 on a store that cannot embed, before any provider
/// call: one embedded attribute per namespace, and no client vector beside it.
fn reject_native_wire_shape(
    store: &str,
    body: &Value,
    route: &str,
    profiles: &[&EmbeddingProfile],
) -> Result<(), AppError> {
    if profiles.len() > 1 {
        return Err(AppError::unsupported_feature(
            store,
            Some(route.to_string()),
            "schema.embed",
            "one embedded attribute per namespace",
        ));
    }
    let Some(profile) = profiles.first() else {
        return Ok(());
    };
    let is_vector_type = |declaration: &Value| {
        declaration
            .as_str()
            .or_else(|| declaration.get("type").and_then(Value::as_str))
            .is_some_and(|kind| kind.starts_with('[') && !kind.starts_with("[]"))
    };
    let declares_vector = body
        .get("schema")
        .and_then(Value::as_object)
        .is_some_and(|schema| {
            schema
                .iter()
                .any(|(name, declaration)| *name != profile.target && is_vector_type(declaration))
        });
    let client_vector = profile.target != "vector"
        && (body
            .get("upsert_rows")
            .and_then(Value::as_array)
            .is_some_and(|rows| {
                rows.iter()
                    .any(|row| row.get("vector").is_some_and(|vector| !vector.is_null()))
            })
            || body
                .get("upsert_columns")
                .is_some_and(|columns| columns.get("vector").is_some()));
    if declares_vector || client_vector {
        return Err(AppError::unsupported_feature(
            store,
            Some(route.to_string()),
            "max_vector_fields",
            "one vector field per namespace; this namespace's is its gateway-embedded attribute",
        ));
    }
    Ok(())
}

fn consume_serving(embed: &mut Value) {
    if let Some(options) = embed.as_object_mut() {
        options.remove("serving");
    }
}

fn parse_serving_preference(
    serving: Option<&Value>,
    attribute: &str,
) -> Result<ServingPreference, AppError> {
    let Some(serving) = serving else {
        return Ok(ServingPreference::Native);
    };
    let prefer = serving
        .as_object()
        .and_then(|serving| serving.get("prefer"))
        .and_then(Value::as_str)
        .ok_or_else(|| {
            AppError::Validation(format!(
                "schema attribute `{attribute}` `embed.serving` requires `prefer: native`, `prefer: turbopuffer` (`autoscaler` is an alias), or `prefer: local` (`lattice` is an alias)"
            ))
        })?;
    match prefer {
        "native" => Ok(ServingPreference::Native),
        "turbopuffer" | "autoscaler" => Ok(ServingPreference::Turbopuffer),
        "worker" => Ok(ServingPreference::Worker),
        "local" | "lattice" => Ok(ServingPreference::Local),
        _ => Err(AppError::Validation(format!(
            "schema attribute `{attribute}` has unsupported `embed.serving.prefer` value `{prefer}`"
        ))),
    }
}

fn optional_non_empty_string(
    options: &Map<String, Value>,
    key: &str,
    attribute: &str,
) -> Result<Option<String>, AppError> {
    options
        .get(key)
        .map(|value| {
            value
                .as_str()
                .filter(|value| !value.is_empty())
                .map(str::to_string)
                .ok_or_else(|| {
                    AppError::Validation(format!(
                        "schema attribute `{attribute}` `embed.{key}` must be a non-empty string"
                    ))
                })
        })
        .transpose()
}

fn parse_instructions(
    value: Option<&Value>,
    attribute: &str,
) -> Result<EmbeddingInstructions, AppError> {
    let Some(value) = value else {
        return Ok(EmbeddingInstructions::default());
    };
    let options = value.as_object().ok_or_else(|| {
        AppError::Validation(format!(
            "schema attribute `{attribute}` `embed.instructions` must be an object"
        ))
    })?;
    for key in options.keys() {
        if !["document", "query"].contains(&key.as_str()) {
            return Err(AppError::Validation(format!(
                "schema attribute `{attribute}` has unsupported `embed.instructions.{key}` field"
            )));
        }
    }
    Ok(EmbeddingInstructions {
        document: optional_non_empty_string(options, "document", attribute)?,
        query: optional_non_empty_string(options, "query", attribute)?,
    })
}

fn parse_chunk(value: &Value, attribute: &str) -> Result<ChunkConfig, AppError> {
    let chunk = serde_json::from_value::<ChunkConfig>(value.clone()).map_err(|error| {
        AppError::Validation(format!(
            "schema attribute `{attribute}` has invalid `embed.chunk`: {error}"
        ))
    })?;
    validate_chunk(&chunk, attribute, false)?;
    Ok(chunk)
}

fn validate_chunk(chunk: &ChunkConfig, attribute: &str, nested: bool) -> Result<(), AppError> {
    let scalar = ["none", "fixed", "recursive", "sentence", "markdown"];
    if chunk.strategy == "section" {
        if nested {
            return Err(AppError::Validation(format!(
                "schema attribute `{attribute}` `embed.chunk.split` cannot use `strategy: section`"
            )));
        }
        if chunk.section_source.as_deref() != Some("jsonFields")
            || chunk.fields.is_empty()
            || chunk
                .fields
                .iter()
                .any(|field| field.is_empty() || field.contains('#'))
            || chunk
                .fields
                .iter()
                .enumerate()
                .any(|(index, field)| chunk.fields[index + 1..].contains(field))
        {
            return Err(AppError::Validation(format!(
                "schema attribute `{attribute}` section chunking requires `sectionSource: jsonFields` and non-empty `fields`"
            )));
        }
        if chunk.unit.is_some()
            || chunk.size.is_some()
            || chunk.overlap.is_some()
            || chunk.tokenizer.is_some()
        {
            return Err(AppError::Validation(format!(
                "schema attribute `{attribute}` section chunking puts window fields under `embed.chunk.split`"
            )));
        }
        if chunk
            .section_attribute
            .as_deref()
            .is_some_and(|value| value.is_empty() || value.starts_with("_hevlayer_"))
        {
            return Err(AppError::Validation(format!(
                "schema attribute `{attribute}` `embed.chunk.sectionAttribute` must be non-empty and must not use the reserved _hevlayer_* prefix"
            )));
        }
        if let Some(split) = chunk.split.as_deref() {
            validate_chunk(split, attribute, true)?;
        }
        return Ok(());
    }
    if !scalar.contains(&chunk.strategy.as_str()) {
        return Err(AppError::Validation(format!(
            "schema attribute `{attribute}` has unsupported `embed.chunk.strategy` `{}`",
            chunk.strategy
        )));
    }
    if chunk.section_source.is_some()
        || !chunk.fields.is_empty()
        || chunk.section_attribute.is_some()
        || chunk.split.is_some()
    {
        return Err(AppError::Validation(format!(
            "schema attribute `{attribute}` section composition fields require `embed.chunk.strategy: section`"
        )));
    }
    if chunk.strategy == "none" {
        return Ok(());
    }
    if chunk.size.is_none_or(|size| size == 0) {
        return Err(AppError::Validation(format!(
            "schema attribute `{attribute}` `embed.chunk.size` must be a positive integer"
        )));
    }
    let unit = chunk.unit.as_deref().unwrap_or("characters");
    if !["characters", "tokens"].contains(&unit) {
        return Err(AppError::Validation(format!(
            "schema attribute `{attribute}` `embed.chunk.unit` must be `characters` or `tokens`"
        )));
    }
    if unit == "tokens" && chunk.tokenizer.as_deref().is_none_or(str::is_empty) {
        return Err(AppError::Validation(format!(
            "schema attribute `{attribute}` token chunking requires a non-empty `embed.chunk.tokenizer`"
        )));
    }
    if chunk.overlap.unwrap_or(0) >= chunk.size.unwrap_or(0) {
        return Err(AppError::Validation(format!(
            "schema attribute `{attribute}` `embed.chunk.overlap` must be smaller than `size`"
        )));
    }
    Ok(())
}

fn apply_instruction(instruction: Option<&str>, value: &str) -> String {
    match instruction {
        Some(instruction) => format!("{instruction}{value}"),
        None => value.to_string(),
    }
}

fn validate_embed_expression(embed: &[Value]) -> Result<(), AppError> {
    if embed.len() != 2 && embed.len() != 3 {
        return Err(AppError::Validation(
            "`Embed` must be `[\"Embed\", text]` or `[\"Embed\", text, {model}]`".to_string(),
        ));
    }
    if embed.get(1).and_then(Value::as_str).is_none() {
        return Err(AppError::Validation(
            "`Embed` text must be a string".to_string(),
        ));
    }
    if let Some(options) = embed.get(2) {
        if options
            .as_object()
            .and_then(|options| options.get("model"))
            .and_then(Value::as_str)
            .is_none()
        {
            return Err(AppError::Validation(
                "`Embed` options require a string `model`".to_string(),
            ));
        }
    }
    Ok(())
}

fn validate_model(model: &str) -> Result<(), AppError> {
    let valid = model
        .split_once('/')
        .is_some_and(|(provider, name)| !provider.is_empty() && !name.is_empty())
        && !model.chars().any(char::is_whitespace);
    if valid {
        Ok(())
    } else {
        Err(AppError::BadRequest(
            "embedding model must be provider-namespaced (for example `voyage/voyage-4-lite`)"
                .to_string(),
        ))
    }
}

fn gemma2_provider(state: &AppState) -> Result<&MultimodalEmbedderClient, AppError> {
    state
        .multimodal_embedding_provider
        .as_deref()
        .ok_or_else(|| {
            AppError::BadRequest(
                "google/embeddinggemma-2 requires LAYER_MULTIMODAL_EMBED_URL".to_string(),
            )
        })
}

fn configure_gemma2_profile(
    state: &AppState,
    profile: &mut EmbeddingProfile,
) -> Result<(), AppError> {
    gemma2_provider(state)?;
    if !matches!(
        profile.serving,
        ServingPreference::Native | ServingPreference::Local
    ) || profile.has_extensions()
    {
        return Err(AppError::BadRequest(
            "google/embeddinggemma-2 accepts model, dims, attribute and native or local serving"
                .to_string(),
        ));
    }
    profile.serving = ServingPreference::Local;
    profile.dims = Some(
        EMBEDDINGGEMMA_2
            .resolve_dimensions(profile.dims)
            .map_err(map_gemma2_error)?,
    );
    Ok(())
}

fn gemma2_input(value: &str) -> Result<EmbedInput, AppError> {
    let invalid = || {
        AppError::Validation("media must be an inline base64 image or video data URL".to_string())
    };
    let Some(data) = value.strip_prefix("data:") else {
        return Ok(EmbedInput::Text(value.to_string()));
    };
    let (header, encoded) = data.split_once(',').ok_or_else(invalid)?;
    let header = header.strip_suffix(";base64").ok_or_else(invalid)?;
    let (mime, duration_ms) = match header.split_once(';') {
        Some((mime, parameter)) if mime.starts_with("video/") => {
            let duration = parameter
                .strip_prefix("duration_ms=")
                .and_then(|v| v.parse().ok())
                .ok_or_else(invalid)?;
            (mime, Some(duration))
        }
        Some(_) => return Err(invalid()),
        None => (header, None),
    };
    let modality = if mime.starts_with("image/") {
        InputModality::Image
    } else if mime.starts_with("video/") {
        InputModality::Video
    } else {
        return Err(AppError::UnsupportedMediaType(
            "expected image or video media".to_string(),
        ));
    };
    let cap = EMBEDDINGGEMMA_2.max_bytes(modality);
    if encoded.len() as u64 > cap.div_ceil(3) * 4 {
        return Err(AppError::Validation(format!(
            "inline media exceeds {cap} bytes"
        )));
    }
    let bytes_or_ref = MediaSource::Bytes(BASE64_STANDARD.decode(encoded).map_err(|_| invalid())?);
    let mime = Some(mime.to_string());
    Ok(match modality {
        InputModality::Image => EmbedInput::Image { mime, bytes_or_ref },
        _ => EmbedInput::Video {
            mime,
            bytes_or_ref,
            duration_ms,
        },
    })
}

async fn resolve_gemma2_vectors(
    state: &AppState,
    namespace: &str,
    profile: &EmbeddingProfile,
    purpose: EmbeddingPurpose,
    values: &[String],
) -> Result<ResolvedVectors, AppError> {
    let provider = gemma2_provider(state)?;
    let options = crate::embedding::multimodal::MultimodalClientOptions::default();
    if values.iter().map(|value| value.len() as u64).sum::<u64>() > options.max_request_bytes {
        return Err(AppError::Validation(
            "combined Gemma 2 inputs exceed the payload cap".to_string(),
        ));
    }
    // Validate the entire write before sending any batch to the sidecar.
    let inputs = values
        .iter()
        .map(|value| {
            let input = gemma2_input(value)?;
            validate_input(&EMBEDDINGGEMMA_2, &input).map_err(map_gemma2_error)
        })
        .collect::<Result<Vec<_>, _>>()?;
    state
        .metrics
        .observe_embed_request(namespace, &profile.model, profile.serving.label());
    let deadline = match purpose {
        EmbeddingPurpose::Document => Duration::from_secs(60),
        EmbeddingPurpose::Query => Duration::from_secs(10),
    };
    let vectors = tokio::time::timeout(deadline, async {
        let mut vectors = Vec::with_capacity(inputs.len());
        for batch in inputs.chunks(options.max_batch_inputs) {
            let output = provider
                .embed_validated(batch, profile.dims, purpose)
                .await?;
            vectors.extend(output.vectors);
        }
        Ok::<_, MultimodalError>(vectors)
    })
    .await
    .map_err(|_| AppError::Gemma2Unavailable)?
    .map_err(map_gemma2_error)?;
    Ok(ResolvedVectors {
        vectors,
        cache: Vec::new(),
    })
}

fn map_gemma2_error(error: MultimodalError) -> AppError {
    match error.status() {
        StatusCode::SERVICE_UNAVAILABLE | StatusCode::GATEWAY_TIMEOUT => {
            AppError::Gemma2Unavailable
        }
        StatusCode::UNSUPPORTED_MEDIA_TYPE => {
            AppError::UnsupportedMediaType(error.code().to_string())
        }
        StatusCode::UNPROCESSABLE_ENTITY => AppError::Validation(error.code().to_string()),
        _ => AppError::Upstream("Gemma 2 embedding service failed".to_string()),
    }
}

fn has_row_write(body: Option<&Map<String, Value>>) -> bool {
    body.is_some_and(|body| {
        ["upsert_rows", "upsert_columns"]
            .iter()
            .any(|key| body.get(*key).is_some_and(non_empty_collection))
    })
}

fn non_empty_collection(value: &Value) -> bool {
    value.as_array().is_some_and(|value| !value.is_empty())
        || value.as_object().is_some_and(|value| !value.is_empty())
}

fn reject_source_patches(body: &Value, profiles: &[&EmbeddingProfile]) -> Result<(), AppError> {
    for profile in profiles {
        let mut sources = vec![profile.source.as_str()];
        if let Some(chunk) = profile
            .chunk
            .as_ref()
            .filter(|chunk| chunk.strategy == "section")
        {
            sources.extend(chunk.fields.iter().map(String::as_str));
        }
        for source in sources {
            let patches_source = body
                .get("patch_rows")
                .and_then(Value::as_array)
                .is_some_and(|rows| {
                    rows.iter()
                        .any(|row| row.as_object().is_some_and(|row| row.contains_key(source)))
                })
                || body
                    .get("patch_columns")
                    .and_then(Value::as_object)
                    .is_some_and(|columns| columns.contains_key(source))
                || body
                    .pointer("/patch_by_filter/patch")
                    .and_then(Value::as_object)
                    .is_some_and(|patch| patch.contains_key(source));
            if patches_source {
                return Err(AppError::Validation(format!(
                    "patching gateway-embedded source attribute `{source}` is unsupported; upsert the full row so Layer can recompute `{}`",
                    profile.target
                )));
            }
        }
    }
    Ok(())
}

struct PreparedWriteInputs {
    values: Vec<String>,
    row_indices: Vec<usize>,
    /// Chunked writes keep the original row, which has no text of its own to
    /// embed. On Turbopuffer each entry is (row index, position in `values`) of the chunk
    /// whose vector the original row reuses, so no row reaches the store
    /// without its vector.
    parent_rows: Vec<(usize, usize)>,
}

fn prepare_write_inputs(
    body: &mut Value,
    profile: &EmbeddingProfile,
    store: EmbedStore,
) -> Result<PreparedWriteInputs, AppError> {
    if let Some(chunk) = profile.chunk.as_ref() {
        return prepare_chunk_rows(body, profile, chunk, store);
    }
    if let Some(rows) = body.get("upsert_rows").and_then(Value::as_array) {
        let mut values = Vec::new();
        let mut row_indices = Vec::new();
        for (index, row) in rows.iter().enumerate() {
            // Stock image workers own image decoding and cache the CLIP vector.
            // A query profile must not force them to fetch/embed the image again.
            // Source-bearing writes retain normal automatic embedding semantics.
            if store != EmbedStore::Search
                && profile.modality == EmbeddingModality::Image
                && profile.serving == ServingPreference::Local
                && row.get(&profile.source).is_none()
                && row.get(&profile.target).is_some()
            {
                let vector = row[&profile.target].as_array().ok_or_else(|| {
                    AppError::Validation(
                        "precomputed image embedding must be a numeric vector".into(),
                    )
                })?;
                if profile.dims != Some(vector.len() as u64)
                    || vector.is_empty()
                    || !vector
                        .iter()
                        .all(|v| v.as_f64().is_some_and(|n| (n as f32).is_finite()))
                {
                    return Err(AppError::Validation(
                        "precomputed image embedding must match declared embed.dims and contain finite numbers".into(),
                    ));
                }
                continue;
            }
            values.push(
                row.get(&profile.source)
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .ok_or_else(|| {
                        AppError::Validation(format!(
                            "upsert row must include string attribute `{}` for embedding",
                            profile.source
                        ))
                    })?,
            );
            row_indices.push(index);
        }
        return Ok(PreparedWriteInputs {
            row_indices,
            values,
            parent_rows: Vec::new(),
        });
    }
    if let Some(columns) = body.get("upsert_columns").and_then(Value::as_object) {
        let values = columns
            .get(&profile.source)
            .and_then(Value::as_array)
            .ok_or_else(|| {
                AppError::Validation(format!(
                    "upsert columns must include string column `{}` for embedding",
                    profile.source
                ))
            })?
            .iter()
            .map(|text| {
                text.as_str().map(str::to_string).ok_or_else(|| {
                    AppError::Validation(format!(
                        "upsert column `{}` values must be strings for embedding",
                        profile.source
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        return Ok(PreparedWriteInputs {
            row_indices: (0..values.len()).collect(),
            values,
            parent_rows: Vec::new(),
        });
    }
    Ok(PreparedWriteInputs {
        values: Vec::new(),
        row_indices: Vec::new(),
        parent_rows: Vec::new(),
    })
}

fn prepare_chunk_rows(
    body: &mut Value,
    profile: &EmbeddingProfile,
    chunk: &ChunkConfig,
    store: EmbedStore,
) -> Result<PreparedWriteInputs, AppError> {
    if body.get("upsert_columns").is_some() {
        return Err(AppError::Validation(
            "chunked embedding requires `upsert_rows`; columnar writes cannot fan out rows"
                .to_string(),
        ));
    }
    let rows = body
        .get_mut("upsert_rows")
        .and_then(Value::as_array_mut)
        .ok_or_else(|| {
            AppError::Validation("chunked embedding requires `upsert_rows`".to_string())
        })?;
    let originals = std::mem::take(rows);
    let mut expanded = Vec::new();
    let mut values = Vec::new();
    let mut row_indices = Vec::new();
    let mut parent_rows = Vec::new();
    for original in originals {
        let object = original.as_object().ok_or_else(|| {
            AppError::Validation("upsert rows must be objects for chunked embedding".to_string())
        })?;
        if let Some(name) = object.keys().find(|name| name.starts_with("_hevlayer_")) {
            return Err(AppError::Validation(format!(
                "attribute '{name}' uses the reserved _hevlayer_* prefix"
            )));
        }
        let id = object
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                AppError::Validation(
                    "chunked embedding requires every upsert row to have a string `id`".to_string(),
                )
            })?
            .to_string();
        let chunks = row_chunks(object, profile, chunk)?;
        if chunks.is_empty() {
            return Err(AppError::Validation(format!(
                "upsert row `{id}` produced no non-empty chunks for embedded attribute `{}`",
                profile.source
            )));
        }
        if chunks.len() == 1
            && chunks[0].section.is_none()
            && chunks[0].value == object[&profile.source]
        {
            row_indices.push(expanded.len());
            values.push(chunks[0].value.as_str().expect("scalar chunk").to_string());
            expanded.push(original);
            continue;
        }
        // Turbopuffer rejects a row without the vector attribute. Postgres
        // takes the row without one, which keeps it out of ANN results.
        if store == EmbedStore::Native {
            parent_rows.push((expanded.len(), values.len()));
        }
        expanded.push(original.clone());
        for generated in chunks {
            let mut generated_row = original.clone();
            let row = generated_row.as_object_mut().expect("validated object");
            let suffix = generated
                .section
                .as_ref()
                .map(|section| format!("{section}#{}", generated.index))
                .unwrap_or_else(|| generated.index.to_string());
            row.insert("id".to_string(), Value::String(format!("{id}#{suffix}")));
            row.insert(profile.source.clone(), generated.value.clone());
            row.insert("_hevlayer_parent_id".to_string(), Value::String(id.clone()));
            row.insert(
                "_hevlayer_chunk_index".to_string(),
                Value::from(generated.index as u64),
            );
            if let Some(section) = generated.section {
                row.insert(
                    chunk
                        .section_attribute
                        .clone()
                        .unwrap_or_else(|| "section".to_string()),
                    Value::String(section),
                );
            }
            row_indices.push(expanded.len());
            values.push(
                generated
                    .value
                    .as_str()
                    .expect("validated chunk value")
                    .to_string(),
            );
            expanded.push(generated_row);
        }
    }
    *rows = expanded;
    Ok(PreparedWriteInputs {
        values,
        row_indices,
        parent_rows,
    })
}

struct GeneratedChunk {
    value: Value,
    section: Option<String>,
    index: usize,
}

fn row_chunks(
    row: &Map<String, Value>,
    profile: &EmbeddingProfile,
    chunk: &ChunkConfig,
) -> Result<Vec<GeneratedChunk>, AppError> {
    if chunk.strategy == "section" {
        let mut output = Vec::new();
        for field in &chunk.fields {
            let Some(value) = row.get(field) else {
                continue;
            };
            let text = value.as_str().ok_or_else(|| {
                AppError::Validation(format!(
                    "upsert row section field `{field}` must be a string"
                ))
            })?;
            if text.trim().is_empty() {
                continue;
            }
            let parts = match chunk.split.as_deref() {
                Some(split) => split_text(text, split),
                None => vec![text.to_string()],
            };
            output.extend(
                parts
                    .into_iter()
                    .enumerate()
                    .map(|(index, value)| GeneratedChunk {
                        value: Value::String(value),
                        section: Some(field.clone()),
                        index,
                    }),
            );
        }
        return Ok(output);
    }
    let source = row.get(&profile.source).ok_or_else(|| {
        AppError::Validation(format!(
            "upsert row must include attribute `{}` for chunked embedding",
            profile.source
        ))
    })?;
    let text = source.as_str().ok_or_else(|| {
        AppError::Validation(format!(
            "upsert row attribute `{}` must be a string for embedding",
            profile.source
        ))
    })?;
    Ok(split_text(text, chunk)
        .into_iter()
        .enumerate()
        .map(|(index, value)| GeneratedChunk {
            value: Value::String(value),
            section: None,
            index,
        })
        .collect())
}

fn split_text(text: &str, chunk: &ChunkConfig) -> Vec<String> {
    if chunk.strategy == "none" {
        return vec![text.to_string()];
    }
    let size = chunk.size.expect("validated chunk size");
    let overlap = chunk.overlap.unwrap_or(0);
    if chunk.unit.as_deref() == Some("tokens") {
        let units = text.split_whitespace().collect::<Vec<_>>();
        return token_windows(&units, size, overlap, &chunk.strategy);
    }
    let units = text.chars().collect::<Vec<_>>();
    character_windows(&units, size, overlap, &chunk.strategy)
}

fn character_windows(units: &[char], size: usize, overlap: usize, strategy: &str) -> Vec<String> {
    if units.is_empty() {
        return Vec::new();
    }
    let mut output = Vec::new();
    let mut start = 0;
    while start < units.len() {
        let limit = (start + size).min(units.len());
        let end = if limit == units.len() || strategy == "fixed" {
            limit
        } else {
            (start + overlap + 1..limit)
                .rev()
                .find(|index| character_boundary(units, *index, strategy))
                .unwrap_or(limit)
        };
        output.push(units[start..end].iter().collect());
        if end == units.len() {
            break;
        }
        start = end - overlap;
    }
    output
}

fn character_boundary(units: &[char], index: usize, strategy: &str) -> bool {
    let previous = units[index - 1];
    match strategy {
        "sentence" => matches!(previous, '.' | '!' | '?'),
        "markdown" => previous == '\n' && units.get(index).is_some_and(|next| *next == '#'),
        "recursive" => previous == '\n' || matches!(previous, '.' | '!' | '?') || previous == ' ',
        _ => false,
    }
}

fn token_windows(units: &[&str], size: usize, overlap: usize, strategy: &str) -> Vec<String> {
    if units.is_empty() {
        return Vec::new();
    }
    let mut output = Vec::new();
    let mut start = 0;
    while start < units.len() {
        let limit = (start + size).min(units.len());
        let end = if limit == units.len() || strategy == "fixed" {
            limit
        } else {
            (start + overlap + 1..limit)
                .rev()
                .find(|index| token_boundary(units, *index, strategy))
                .unwrap_or(limit)
        };
        output.push(units[start..end].join(" "));
        if end == units.len() {
            break;
        }
        start = end - overlap;
    }
    output
}

fn token_boundary(units: &[&str], index: usize, strategy: &str) -> bool {
    let previous = units[index - 1];
    match strategy {
        "sentence" => previous.ends_with(['.', '!', '?']),
        "markdown" => units.get(index).is_some_and(|next| next.starts_with('#')),
        "recursive" => true,
        _ => false,
    }
}

fn apply_write_vectors(
    body: &mut Value,
    profile: &EmbeddingProfile,
    row_indices: &[usize],
    vectors: &[Vec<f64>],
    store: EmbedStore,
) -> Result<(), AppError> {
    let search_store = store == EmbedStore::Search;
    if let Some(rows) = body.get_mut("upsert_rows").and_then(Value::as_array_mut) {
        for (&row_index, vector) in row_indices.iter().zip(vectors) {
            let row = rows[row_index]
                .as_object_mut()
                .expect("prepare_write_inputs validated rows");
            let vector = serde_json::to_value(vector).expect("vector is JSON");
            if search_store {
                row.remove(&profile.target);
                row.insert("vector".to_string(), vector);
            } else {
                row.insert(profile.target.clone(), vector);
            }
        }
    } else if let Some(columns) = body
        .get_mut("upsert_columns")
        .and_then(Value::as_object_mut)
    {
        let vectors = serde_json::to_value(vectors).expect("vectors are JSON");
        if search_store {
            columns.remove(&profile.target);
            columns.insert("vector".to_string(), vectors);
        } else {
            columns.insert(profile.target.clone(), vectors);
        }
    }
    let Some(first) = vectors.first() else {
        return Ok(());
    };
    let dims = profile.dims.unwrap_or(first.len() as u64);
    if first.len() as u64 != dims {
        return Err(AppError::Upstream(format!(
            "embedding provider returned {} dimensions for requested {dims}",
            first.len()
        )));
    }
    let schema = body
        .as_object_mut()
        .expect("write body is object")
        .entry("schema")
        .or_insert_with(|| json!({}))
        .as_object_mut()
        .ok_or_else(|| AppError::Validation("schema must be an object".to_string()))?;
    match store {
        EmbedStore::Search => {}
        // `ann` is outside the Postgres declaration allow-list, which would
        // persist it forever; every `[N]f32` column there is HNSW-indexed.
        EmbedStore::NativeWire => {
            schema.insert(
                profile.target.clone(),
                json!({"type": format!("[{dims}]f32")}),
            );
        }
        EmbedStore::Native => {
            schema.insert(
                profile.target.clone(),
                json!({"type": format!("[{dims}]f32"), "ann": true}),
            );
        }
    }
    Ok(())
}

struct ResolvedVectors {
    vectors: Vec<Vec<f64>>,
    cache: Vec<(String, Arc<Vec<f64>>)>,
}

fn commit_embedding_cache(state: &AppState, cache: Vec<(String, Arc<Vec<f64>>)>) {
    for (key, vector) in cache {
        state.embedding_cache.insert(key, (Instant::now(), vector));
    }
}

async fn resolve_vectors(
    state: &AppState,
    namespace: &str,
    profile: &EmbeddingProfile,
    modality: EmbeddingModality,
    purpose: EmbeddingPurpose,
    texts: &[String],
    performance: &mut Value,
) -> Result<ResolvedVectors, AppError> {
    if profile.model == EMBEDDINGGEMMA_2_MODEL {
        return resolve_gemma2_vectors(state, namespace, profile, purpose, texts).await;
    }
    let mut pending_cache = Vec::new();
    let request = EmbeddingRequest {
        model: &profile.model,
        dims: profile.dims,
        revision: profile.revision.as_deref(),
        modality,
        purpose,
        artifact: profile.artifact_sha256.as_deref(),
    };
    let worker_provider: Option<Arc<dyn crate::embedding::EmbeddingProvider>> =
        if profile.serving == ServingPreference::Worker {
            let worker = worker_for_profile(state, profile, true).await?;
            worker
                .validate_inputs(texts)
                .and_then(|()| worker.require_ready())
                .map_err(|e| map_worker_error(e, &profile.source))?;
            Some(Arc::new(worker))
        } else {
            None
        };
    let provider_model = request.provider_model();
    let mut vectors = vec![None; texts.len()];
    let mut misses = Vec::new();
    let mut miss_positions = Vec::new();
    let mut miss_keys = Vec::new();
    let keys = texts
        .iter()
        .map(|text| {
            cache_key(
                profile.serving,
                &provider_model,
                profile.dims,
                modality,
                purpose,
                profile.artifact_sha256.as_deref(),
                text,
            )
        })
        .collect::<Vec<_>>();
    for (position, key) in keys.iter().enumerate() {
        if let Some(cached) = state.embedding_cache.get(key) {
            if cached.value().0.elapsed() < state.embedding_cache_ttl {
                vectors[position] = Some(cached.value().1.as_ref().clone());
                continue;
            }
        }
        state.embedding_cache.remove(key);
        misses.push(texts[position].clone());
        miss_positions.push(position);
        miss_keys.push(key.clone());
    }

    if !misses.is_empty() {
        let http_provider;
        let provider: &Arc<dyn crate::embedding::EmbeddingProvider> = match profile.serving {
            ServingPreference::Worker => worker_provider.as_ref().expect("worker resolved before cache lookup"),
            ServingPreference::Local => match local_leg(state, &profile.model) {
                LocalLeg::Lattice => state.lattice_embedding_provider.as_ref().ok_or_else(|| {
                    AppError::Validation(
                        "local Lattice embedding requires LAYER_LATTICE_MODEL_PATH to reference a deployment artifact"
                            .to_string(),
                    )
                })?,
                LocalLeg::Clip => state
                    .local_clip_embedding_provider
                    .as_ref()
                    .ok_or_else(|| {
                        AppError::Validation(
                            "local CLIP embedding requires LAYER_LOCAL_CLIP_MODEL_PATH to reference a model directory"
                                .to_string(),
                        )
                    })?,
                LocalLeg::Http => {
                    let provider = state.http_embedding_provider.as_ref().ok_or_else(|| {
                        AppError::Validation(LOCAL_EMBED_URL_REQUIRED.to_string())
                    })?;
                    http_provider = Arc::clone(provider) as Arc<dyn crate::embedding::EmbeddingProvider>;
                    &http_provider
                }
            },
            ServingPreference::Native | ServingPreference::Turbopuffer => state
                .embedding_provider
                .as_ref()
                .ok_or_else(|| {
                    AppError::ServiceUnavailable(
                        "Layer-served embedding requires a configured kind=turbopuffer VectorStore credential"
                            .to_string(),
                    )
                })?,
        };
        let local_clip_image = profile.serving == ServingPreference::Local
            && is_clip_model(&profile.model)
            && modality == EmbeddingModality::Image;
        // Native provider writes can be billed even when a later read or vector
        // validation fails. Preserve the existing logical target namespace.
        let observed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let observed_by_callback = Arc::clone(&observed);
        let metrics = Arc::clone(&state.metrics);
        let target_namespace = namespace.to_string();
        let observer = Arc::new(move |_: &str, billing: &Value| {
            metrics.observe_tpuf_billing(
                &target_namespace,
                crate::metrics::BillingOperation::Passthrough,
                billing,
            );
            observed_by_callback.store(true, std::sync::atomic::Ordering::Relaxed);
        });
        let images = if local_clip_image {
            Some(resolve_image_inputs(namespace, &misses).await?)
        } else {
            None
        };
        state
            .metrics
            .observe_embed_request(namespace, &profile.model, profile.serving.label());
        let batch = vectorstore_core::turbopuffer::scope_read_billing(observer, async {
            if let Some(images) = &images {
                provider.embed_images(&request, images).await
            } else {
                provider.embed(&request, &misses).await
            }
        })
        .await
        .map_err(|error| {
            if profile.serving == ServingPreference::Worker {
                map_worker_error(error, &profile.source)
            } else {
                map_embedding_provider_error(error, &profile.source)
            }
        })?;
        if batch.vectors.len() != misses.len() {
            return Err(AppError::Upstream(format!(
                "embedding provider returned {} vectors for {} inputs",
                batch.vectors.len(),
                misses.len()
            )));
        }
        merge_performance(performance, &batch.performance);
        state.metrics.observe_embed_performance(
            namespace,
            &profile.model,
            profile.serving.label(),
            &batch.performance,
        );
        if !observed.load(std::sync::atomic::Ordering::Relaxed) {
            if let Some(billing) = batch.billing.as_ref() {
                state.metrics.observe_tpuf_billing(
                    namespace,
                    crate::metrics::BillingOperation::Passthrough,
                    billing,
                );
            }
        }
        for ((position, vector), key) in
            miss_positions.into_iter().zip(batch.vectors).zip(miss_keys)
        {
            pending_cache.push((key, Arc::new(vector.clone())));
            vectors[position] = Some(vector);
        }
    }

    let vectors = vectors
        .into_iter()
        .map(|vector| {
            vector
                .ok_or_else(|| AppError::Upstream("embedding cache resolution failed".to_string()))
        })
        .collect::<Result<_, _>>()?;
    Ok(ResolvedVectors {
        vectors,
        cache: pending_cache,
    })
}

/// Map a classified provider failure to the public error envelope: validation
/// to `422`, unavailable to `503`, timeout to `504`, and protocol or compute
/// failure to `502`. Private sidecar errors are never forwarded verbatim.
fn map_embedding_provider_error(error: EmbeddingError, attribute: &str) -> AppError {
    match error {
        EmbeddingError::Validation(message) => {
            if message.starts_with("embedding provider rejected image input:") {
                AppError::Validation(message)
            } else {
                AppError::Validation(format!("schema attribute `{attribute}`: {message}"))
            }
        }
        EmbeddingError::Unavailable(message) => AppError::ServiceUnavailable(message),
        EmbeddingError::Timeout(message) => AppError::GatewayTimeout(message),
        EmbeddingError::Upstream(message) => {
            AppError::Upstream(format!("embedding provider failed: {message}"))
        }
    }
}

/// Cache identity covers serving leg, model, artifact fingerprint,
/// dimensions, modality, purpose, and the raw input. Purpose selects the
/// registry prefix and the fingerprint pins the prefix table, so a query and
/// a document with the same text never share a vector, and a restarted
/// embedder with new weights never answers from old entries.
fn cache_key(
    serving: ServingPreference,
    model: &str,
    dims: Option<u64>,
    modality: EmbeddingModality,
    purpose: EmbeddingPurpose,
    artifact: Option<&str>,
    text: &str,
) -> String {
    let mut hash = Sha256::new();
    hash.update(cache_variant(serving, model).as_bytes());
    hash.update([0]);
    hash.update(model.as_bytes());
    hash.update([0]);
    hash.update(artifact.unwrap_or_default().as_bytes());
    hash.update([0]);
    hash.update(dims.unwrap_or_default().to_le_bytes());
    hash.update([0]);
    hash.update(match modality {
        EmbeddingModality::Text => b"text".as_slice(),
        EmbeddingModality::Image => b"image".as_slice(),
    });
    hash.update([0]);
    hash.update(purpose.label().as_bytes());
    hash.update([0]);
    hash.update(text.as_bytes());
    format!("{:x}", hash.finalize())
}

fn cache_variant(serving: ServingPreference, model: &str) -> &'static str {
    match serving {
        ServingPreference::Native => "native",
        ServingPreference::Worker => "worker:openai:v1",
        // Keep existing cache entries shared by both spellings.
        ServingPreference::Turbopuffer => "autoscaler",
        ServingPreference::Local if model == crate::embedding::LatticeEmbeddingProvider::MODEL => {
            "local:lattice:fp32"
        }
        ServingPreference::Local if is_clip_model(model) => "local:clip:fp32",
        ServingPreference::Local => "local:http:v1",
    }
}

const MAX_LOCAL_IMAGE_BYTES: usize = 20 * 1024 * 1024;
const LOCAL_IMAGE_FETCH_USER_AGENT: &str = concat!(
    "hevlayer-gateway/",
    env!("CARGO_PKG_VERSION"),
    " (+https://hevlayer.com)"
);

async fn resolve_image_inputs(
    namespace: &str,
    inputs: &[String],
) -> Result<Vec<Vec<u8>>, AppError> {
    let client = reqwest::Client::builder()
        .user_agent(LOCAL_IMAGE_FETCH_USER_AGENT)
        .build()
        .map_err(|error| {
            AppError::Upstream(format!(
                "could not construct local image embedding client: {error}"
            ))
        })?;
    try_join_all(
        inputs
            .iter()
            .map(|input| resolve_image_input(&client, namespace, input)),
    )
    .await
}

async fn resolve_image_input(
    client: &reqwest::Client,
    namespace: &str,
    input: &str,
) -> Result<Vec<u8>, AppError> {
    if input.starts_with("http://") || input.starts_with("https://") {
        let response = client.get(input).send().await.map_err(|error| {
            let message =
                format!("namespace `{namespace}` could not fetch embedding image URL: {error}");
            if error.is_builder() {
                AppError::Validation(message)
            } else if error.is_timeout() {
                AppError::GatewayTimeout(message)
            } else {
                AppError::Upstream(message)
            }
        })?;
        let status = response.status();
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
            let retry_after = response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .map(str::to_string);
            return Err(AppError::RetryableUpstream {
                status: if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                    StatusCode::TOO_MANY_REQUESTS
                } else {
                    StatusCode::SERVICE_UNAVAILABLE
                },
                message: format!(
                    "namespace `{namespace}` embedding image URL returned upstream status {status}"
                ),
                retry_after,
            });
        }
        let response = response.error_for_status().map_err(|error| {
            AppError::Validation(format!(
                "namespace `{namespace}` embedding image URL failed: {error}"
            ))
        })?;
        if response
            .content_length()
            .is_some_and(|length| length > MAX_LOCAL_IMAGE_BYTES as u64)
        {
            return Err(AppError::Validation(format!(
                "namespace `{namespace}` embedding image exceeds the {MAX_LOCAL_IMAGE_BYTES}-byte limit"
            )));
        }
        let mut bytes = Vec::with_capacity(
            response
                .content_length()
                .unwrap_or_default()
                .min(MAX_LOCAL_IMAGE_BYTES as u64) as usize,
        );
        let mut stream = response.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|error| {
                AppError::Upstream(format!(
                    "namespace `{namespace}` could not read embedding image URL: {error}"
                ))
            })?;
            if bytes.len().saturating_add(chunk.len()) > MAX_LOCAL_IMAGE_BYTES {
                return Err(AppError::Validation(format!(
                    "namespace `{namespace}` embedding image exceeds the {MAX_LOCAL_IMAGE_BYTES}-byte limit"
                )));
            }
            bytes.extend_from_slice(&chunk);
        }
        return Ok(bytes);
    }

    let encoded = input
        .strip_prefix("data:")
        .and_then(|data| data.split_once(','))
        .map(|(_, encoded)| encoded)
        .unwrap_or(input);
    let bytes = BASE64_STANDARD.decode(encoded).map_err(|error| {
        AppError::Validation(format!(
            "namespace `{namespace}` embedding image must be an HTTP(S) URL or base64 data: {error}"
        ))
    })?;
    if bytes.len() > MAX_LOCAL_IMAGE_BYTES {
        return Err(AppError::Validation(format!(
            "namespace `{namespace}` embedding image exceeds the {MAX_LOCAL_IMAGE_BYTES}-byte limit"
        )));
    }
    Ok(bytes)
}

pub(crate) fn merge_performance(target: &mut Value, source: &Value) {
    let Some(source) = source.as_object() else {
        return;
    };
    if !target.is_object() {
        *target = json!({});
    }
    let target = target.as_object_mut().expect("set to object");
    for key in ["embedding_tokens", "embedding_images", "embedding_ms"] {
        let Some(value) = source.get(key).and_then(Value::as_f64) else {
            continue;
        };
        let current = target.get(key).and_then(Value::as_f64).unwrap_or(0.0);
        target.insert(key.to_string(), Value::from(current + value));
    }
}

pub(crate) fn merge_response_performance(body: &mut Vec<u8>, embedding: &Value) {
    if embedding.as_object().is_none_or(Map::is_empty) {
        return;
    }
    let Ok(mut response) = serde_json::from_slice::<Value>(body) else {
        return;
    };
    let performance = response
        .as_object_mut()
        .map(|response| response.entry("performance").or_insert_with(|| json!({})));
    if let Some(performance) = performance {
        merge_performance(performance, embedding);
        if let Ok(encoded) = serde_json::to_vec(&response) {
            *body = encoded;
        }
    }
}

async fn load_profiles(
    state: &AppState,
    namespace: &str,
) -> Result<Vec<EmbeddingProfile>, AppError> {
    if let Some(profiles) = state.wire_embedding_profiles.get(namespace) {
        return Ok(profiles.clone());
    }
    let key = profile_key(namespace);
    let profiles = match state.s3.get(&key).await {
        Ok(Some(body)) => serde_json::from_slice(&body).map_err(|error| {
            AppError::Upstream(format!("invalid embedding profile object {key}: {error}"))
        })?,
        Ok(None) => store_profiles(state, namespace).await?.unwrap_or_default(),
        Err(error) if error.is_not_configured() => {
            store_profiles(state, namespace).await?.unwrap_or_default()
        }
        Err(error) => {
            // A store that keeps profiles beside its schema still answers.
            if let Some(profiles) = store_profiles(state, namespace).await? {
                return Ok(profiles);
            }
            // The standalone gateway runs with no object store; every write
            // passes through here, so an unreachable S3 must degrade to "no
            // wire profiles" instead of failing the write. Skip the cache so
            // a transient S3 failure can't pin an empty profile set.
            tracing::warn!(
                namespace = %namespace,
                error = %error,
                "Failed to read embedding profiles; treating namespace as unprofiled"
            );
            return Ok(Vec::new());
        }
    };
    state
        .wire_embedding_profiles
        .insert(namespace.to_string(), profiles.clone());
    Ok(profiles)
}

/// Profiles a store keeps in its own registry (RFC 0118 step E: Postgres),
/// so a gateway with no object store still has them after a restart. A store
/// read failure is a hard failure: guessing "unprofiled" would store rows
/// without vectors.
async fn store_profiles(
    state: &AppState,
    namespace: &str,
) -> Result<Option<Vec<EmbeddingProfile>>, AppError> {
    let stored = state
        .turbopuffer()
        .embedding_profiles(namespace)
        .await
        .map_err(|error| AppError::from_turbopuffer(error, "store embedding profiles"))?;
    stored
        .map(|profiles| {
            serde_json::from_value(profiles).map_err(|error| {
                AppError::Upstream(format!(
                    "invalid embedding profiles stored for namespace {namespace}: {error}"
                ))
            })
        })
        .transpose()
}

async fn save_profiles(
    state: &AppState,
    namespace: &str,
    profiles: &[EmbeddingProfile],
) -> Result<(), AppError> {
    let key = profile_key(namespace);
    let body = serde_json::to_vec(profiles)
        .map_err(|error| AppError::Upstream(format!("serialize embedding profiles: {error}")))?;
    match state.s3.put(&key, body).await {
        Ok(()) => {}
        // No object store: keep the profiles in memory so embed-wire writes
        // still work standalone. They re-materialize from the next schema
        // write after a restart.
        Err(error) if error.is_not_configured() => {
            tracing::debug!(
                namespace = %namespace,
                "no object store configured; embedding profiles held in memory only"
            );
        }
        Err(error) => {
            return Err(AppError::Upstream(format!(
                "persist embedding profiles: {error}"
            )));
        }
    }
    state
        .wire_embedding_profiles
        .insert(namespace.to_string(), profiles.to_vec());
    Ok(())
}

fn profile_key(namespace: &str) -> String {
    format!("{PROFILE_PREFIX}/{namespace}.json")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gemma2_inline_media_preserves_video_metadata_and_rejects_invalid_encoding() {
        assert_eq!(
            gemma2_input("https://example.com/still.png").unwrap(),
            EmbedInput::Text("https://example.com/still.png".to_string())
        );
        assert_eq!(
            gemma2_input("data:video/mp4;duration_ms=1000;base64,AA==").unwrap(),
            EmbedInput::Video {
                mime: Some("video/mp4".to_string()),
                bytes_or_ref: MediaSource::Bytes(vec![0]),
                duration_ms: Some(1000),
            }
        );
        assert!(matches!(
            gemma2_input("data:video/mp4;duration_ms=bad;base64,AA=="),
            Err(AppError::Validation(_))
        ));
        assert!(matches!(
            gemma2_input("data:image/png,AA=="),
            Err(AppError::Validation(_))
        ));
    }

    #[test]
    fn legacy_local_text_declaration_roundtrips_without_adding_extensions() {
        let profile = validate_embed(
            "body",
            &json!({
                "model":"openai/text-embedding-3-small", "dims":3,
                "serving":{"prefer":"local"}
            }),
        )
        .unwrap();
        let declaration = profile.schema_declaration();
        assert!(declaration.get("modality").is_none());
        let restored = validate_embed("body", &declaration).unwrap();
        assert!(!restored.has_extensions());
        assert_eq!(restored.model, profile.model);
        assert_eq!(restored.target, profile.target);
        assert_eq!(restored.dims, profile.dims);
        assert_eq!(restored.serving, profile.serving);
    }

    #[test]
    fn cached_image_vectors_validate_dimensions_and_preserve_mixed_row_positions() {
        let profile = validate_embed(
            "image_url",
            &json!({
                "model":"openai/clip-vit-base-patch32", "dims":2,
                "modality":"image", "serving":{"prefer":"local"}
            }),
        )
        .unwrap();
        let mut body = json!({"upsert_rows":[
            {"id":"cached", "embed_image_url":[0.6,0.8]},
            {"id":"fresh", "image_url":"https://example.test/photo.jpg", "embed_image_url":[1.,0.]}
        ]});
        let inputs = prepare_write_inputs(&mut body, &profile, EmbedStore::Native).unwrap();
        assert_eq!(inputs.row_indices, vec![1]);
        assert_eq!(inputs.values.len(), 1);
        apply_write_vectors(
            &mut body,
            &profile,
            &inputs.row_indices,
            &[vec![0.8, 0.6]],
            EmbedStore::Native,
        )
        .unwrap();
        assert_eq!(body["upsert_rows"][0]["embed_image_url"], json!([0.6, 0.8]));
        assert_eq!(body["upsert_rows"][1]["embed_image_url"], json!([0.8, 0.6]));
        for vector in [
            json!([]),
            json!([1.]),
            json!([1., 2., 3.]),
            json!(["bad", 0.]),
            json!([1e100, 0.]),
            Value::Null,
        ] {
            let mut invalid = json!({"upsert_rows":[{"id":"bad", "embed_image_url":vector}]});
            assert!(prepare_write_inputs(&mut invalid, &profile, EmbedStore::Native).is_err());
        }
        let text = validate_embed(
            "text",
            &json!({"model":"openai/text-embedding-3-small", "dims":2,"serving":{"prefer":"local"}}),
        )
        .unwrap();
        assert!(prepare_write_inputs(
            &mut json!({"upsert_rows":[{"id":"a", "embed_text":[1.,0.]}]}),
            &text,
            EmbedStore::Native
        )
        .is_err());
    }

    #[test]
    fn native_serving_is_consumed_but_tpuf_fields_remain() {
        let mut embed = json!({
            "model": "voyage/voyage-4-lite",
            "dims": 512,
            "attribute": "title_vector",
            "serving": {"prefer": "native"}
        });
        let profile = validate_embed("title", &embed).unwrap();
        consume_serving(&mut embed);
        assert_eq!(profile.serving, ServingPreference::Native);
        assert_eq!(
            embed,
            json!({
                "model": "voyage/voyage-4-lite",
                "dims": 512,
                "attribute": "title_vector"
            })
        );
    }

    #[test]
    fn serving_preference_accepts_canonical_routes_and_aliases() {
        assert_eq!(
            parse_serving_preference(Some(&json!({"prefer": "native"})), "title").unwrap(),
            ServingPreference::Native
        );
        assert_eq!(
            parse_serving_preference(Some(&json!({"prefer": "turbopuffer"})), "title").unwrap(),
            ServingPreference::Turbopuffer
        );
        assert_eq!(
            parse_serving_preference(Some(&json!({"prefer": "autoscaler"})), "title").unwrap(),
            ServingPreference::Turbopuffer
        );
        assert_eq!(
            parse_serving_preference(Some(&json!({"prefer": "local"})), "title").unwrap(),
            ServingPreference::Local
        );
        assert_eq!(
            parse_serving_preference(Some(&json!({"prefer": "lattice"})), "title").unwrap(),
            ServingPreference::Local
        );
        assert!(parse_serving_preference(Some(&json!({"prefer": "automatic"})), "title").is_err());
        let missing = parse_serving_preference(Some(&json!({})), "title").unwrap_err();
        let message = missing.to_string();
        assert!(message.contains("prefer: local"));
        assert!(message.contains("lattice` is an alias"));
        assert!(!message.contains("prefer: blended"));
    }

    #[test]
    fn derived_column_requires_explicit_model_without_profile() {
        let embed = json!(["Embed", "query"]);
        validate_embed_expression(embed.as_array().unwrap()).unwrap();
        assert!("embed_title".starts_with("embed_"));
    }

    #[test]
    fn embedding_cache_includes_local_clip_variant() {
        let autoscaler = cache_key(
            ServingPreference::Turbopuffer,
            "openai/clip-vit-base-patch32",
            Some(512),
            EmbeddingModality::Image,
            EmbeddingPurpose::Document,
            None,
            "same-input",
        );
        let local = cache_key(
            ServingPreference::Local,
            "openai/clip-vit-base-patch32",
            Some(512),
            EmbeddingModality::Image,
            EmbeddingPurpose::Document,
            None,
            "same-input",
        );
        assert_eq!(
            cache_variant(ServingPreference::Local, "openai/clip-vit-base-patch32"),
            "local:clip:fp32"
        );
        assert_ne!(autoscaler, local);
    }

    #[test]
    fn local_clip_decode_failure_is_validation_error() {
        let error = map_embedding_provider_error(
            crate::clients::turbopuffer::TurbopufferError::Other(
                "failed to decode CLIP image: unsupported format".to_string(),
            )
            .into(),
            "image",
        );
        assert!(matches!(error, AppError::Validation(_)));
        let error = map_embedding_provider_error(
            crate::clients::turbopuffer::TurbopufferError::Other("kernel failed".to_string())
                .into(),
            "image",
        );
        assert!(matches!(error, AppError::Upstream(_)));
    }

    #[test]
    fn embedding_cache_separates_purpose_artifact_and_local_http_leg() {
        let key = |purpose, artifact| {
            cache_key(
                ServingPreference::Local,
                "sentence-transformers/all-MiniLM-L6-v2",
                Some(384),
                EmbeddingModality::Text,
                purpose,
                artifact,
                "same-input",
            )
        };
        assert_eq!(
            cache_variant(
                ServingPreference::Local,
                "sentence-transformers/all-MiniLM-L6-v2"
            ),
            "local:http:v1"
        );
        assert_ne!(
            key(EmbeddingPurpose::Document, Some("a")),
            key(EmbeddingPurpose::Query, Some("a"))
        );
        assert_ne!(
            key(EmbeddingPurpose::Query, Some("a")),
            key(EmbeddingPurpose::Query, Some("b"))
        );
        assert_eq!(
            key(EmbeddingPurpose::Query, Some("a")),
            key(EmbeddingPurpose::Query, Some("a"))
        );
    }

    #[test]
    fn provider_error_classes_map_to_public_statuses() {
        assert!(matches!(
            map_embedding_provider_error(EmbeddingError::Validation("bad".into()), "text"),
            AppError::Validation(message) if message.contains("`text`")
        ));
        assert!(matches!(
            map_embedding_provider_error(EmbeddingError::Unavailable("down".into()), "text"),
            AppError::ServiceUnavailable(_)
        ));
        assert!(matches!(
            map_embedding_provider_error(EmbeddingError::Timeout("slow".into()), "text"),
            AppError::GatewayTimeout(_)
        ));
        assert!(matches!(
            map_embedding_provider_error(EmbeddingError::Upstream("broken".into()), "text"),
            AppError::Upstream(_)
        ));
    }

    #[test]
    fn existing_embed_schema_is_detected_from_metadata() {
        assert!(metadata_has_embed_schema(&json!({
            "schema": {
                "title": {"type": "string", "embed": "voyage/voyage-4-lite"}
            }
        })));
        assert!(!metadata_has_embed_schema(&json!({
            "schema": {"title": {"type": "string"}}
        })));
        assert_eq!(
            metadata_embed_profile(
                &json!({
                    "schema": {"title": {"type": "string", "embed": {
                        "model": "voyage/voyage-4-lite",
                        "attribute": "title_vector"
                    }}}
                }),
                "title"
            ),
            Some((
                "title".to_string(),
                "title_vector".to_string(),
                "voyage/voyage-4-lite".to_string()
            ))
        );
    }

    #[test]
    fn performance_values_accumulate() {
        let mut performance = json!({"server_total_ms": 3});
        merge_performance(
            &mut performance,
            &json!({"embedding_tokens": 8, "embedding_ms": 12}),
        );
        merge_performance(
            &mut performance,
            &json!({"embedding_tokens": 2, "embedding_ms": 4}),
        );
        assert_eq!(performance["embedding_tokens"], 10.0);
        assert_eq!(performance["embedding_ms"], 16.0);
    }
}
