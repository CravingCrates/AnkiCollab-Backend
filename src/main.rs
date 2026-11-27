#![warn(clippy::all)]
#![warn(clippy::pedantic)]
#![allow(
    clippy::missing_errors_doc,
    clippy::missing_panics_doc,
    clippy::too_many_lines,
    clippy::manual_let_else,
    clippy::implicit_hasher,
    clippy::similar_names,
    clippy::case_sensitive_file_extension_comparisons,
    // Rate-limit math and latency metrics intentionally convert between f64/u64/u32/u128
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_possible_wrap,
    clippy::cast_precision_loss,
)]

pub mod auth;
pub mod cache_manager;
pub mod cache_proxy;
pub mod cache_tokens;
pub mod changelog;
pub mod cleanser;
pub mod contribution_stats;
pub mod database;
pub mod erasure;
pub mod error;
pub mod human_hash;
pub mod inheritance;
pub mod media_logger;
pub mod media_manager;
pub mod media_proxy;
pub mod media_reference_manager;
pub mod media_tokens;
pub mod note_removal;
pub mod notetypes;
pub mod notifications;
pub mod pairing;
pub mod pull;
pub mod push;
pub mod rate_limiter;
pub mod s3_ops;
pub mod s3_throttle;
pub mod stats;
pub mod structs;
pub mod subscription;
pub mod suggestion;
pub mod user_ip_key_extractor;
pub mod webhook;

use std::{collections::HashMap, env, io::Read, sync::Arc, time::Duration};

use database::AppState;

use rate_limiter::RateLimiter;
use s3_throttle::S3Throttle;
use tokio::signal;
use tokio::sync::RwLock;
use tokio_util::task::TaskTracker;

use tower_http::{classify::ServerErrorsFailureClass, trace::TraceLayer};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use auth::AuthenticatedUser;
use axum::{
    extract::{Path, Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post, Router},
    Json,
};
use axum_client_ip::{ClientIp, ClientIpSource};

use std::fs;
use std::net::SocketAddr;

use base64::{engine::general_purpose, Engine as _};
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression;
use hex::encode;
use sha2::{Digest, Sha256};
use std::io::Write;

use crate::user_ip_key_extractor::UserOrIpKeyExtractor;
use tower_governor::{governor::GovernorConfigBuilder, GovernorLayer};

use aws_sdk_s3::Client as S3Client;
use media_tokens::MediaTokenService;

use serde_json::Value;
use uuid::Uuid;

async fn create_deck_link(
    auth_user: AuthenticatedUser,
    State(db_state): State<Arc<AppState>>,
    Json(req): Json<structs::CreateDeckLinkRequest>,
) -> impl IntoResponse {
    if !validate_deck_hash(&req.subscriber_deck_hash) || !validate_deck_hash(&req.base_deck_hash) {
        return (
            StatusCode::BAD_REQUEST,
            "Invalid deck hash format".to_string(),
        );
    }

    match inheritance::create_deck_link(&db_state, auth_user.user_id, req).await {
        Ok(()) => (StatusCode::OK, "Success".to_string()),
        Err(e) => (StatusCode::UNAUTHORIZED, e.to_string()),
    }
}

async fn create_note_links(
    auth_user: AuthenticatedUser,
    State(db_state): State<Arc<AppState>>,
    Json(req): Json<structs::CreateNewNoteLinkRequest>,
) -> impl IntoResponse {
    if !validate_deck_hash(&req.subscriber_deck_hash) || !validate_deck_hash(&req.base_deck_hash) {
        return (
            StatusCode::BAD_REQUEST,
            "Invalid deck hash format".to_string(),
        );
    }

    match inheritance::create_note_links(&db_state, auth_user.user_id, req).await {
        Ok((linked, skipped)) => {
            let payload = serde_json::json!({"linked": linked, "skipped": skipped});
            (StatusCode::OK, serde_json::to_string(&payload).unwrap())
        }
        Err(e) => (StatusCode::UNAUTHORIZED, e.to_string()),
    }
}

fn validate_deck_hash(deck_hash: &str) -> bool {
    let parts: Vec<&str> = deck_hash.split('-').collect();

    // Validate deck hash format: 3, 5, or 6 words (legacy and standard formats)
    if parts.len() != 3 && parts.len() != 5 && parts.len() != 6 {
        // eprintln!(
        //     "Invalid deck hash format (expected 3, 5, or 6 words, got {}): {}",
        //     parts.len(),
        //     deck_hash
        // );
        return false;
    }

    // Each part must be alphabetic only (lowercase for standard, mixed case for legacy)
    if !parts
        .iter()
        .all(|part| !part.is_empty() && part.chars().all(|c| c.is_ascii_alphabetic()))
    {
        // eprintln!("Invalid deck hash format (invalid characters): {deck_hash}");
        return false;
    }

    true
}

fn read_cached_json(file_name: &str) -> Option<String> {
    // Validate that filename ends with .json
    if !file_name.ends_with(".json") {
        eprintln!("Invalid filename: must end with .json: {file_name}");
        return None;
    }

    if file_name.contains('/') || file_name.contains('\\') || file_name.contains("..") {
        eprintln!("Invalid filename: path separators are not allowed: {file_name}");
        return None;
    }

    // Strip .json extension to get the deck hash
    let deck_hash = &file_name[..file_name.len() - 5]; // Remove ".json"

    if !validate_deck_hash(deck_hash) {
        return None;
    }

    let base_dir = std::path::Path::new("/home/cached_files");
    let candidate_path = base_dir.join(file_name);

    let canonical_base = match fs::canonicalize(base_dir) {
        Ok(path) => path,
        Err(_) => return None,
    };

    let canonical_candidate = match fs::canonicalize(&candidate_path) {
        Ok(path) => path,
        Err(_) => return None,
    };

    if !canonical_candidate.starts_with(&canonical_base) {
        eprintln!("Rejected cache file read outside base directory: {file_name}");
        return None;
    }

    fs::read_to_string(canonical_candidate).ok()
}

fn preview_str(s: &str, max: usize) -> String {
    let mut p = s.chars().take(max).collect::<String>();
    if s.len() > max {
        p.push('…');
    }
    p
}

fn decompress_data(engine: &general_purpose::GeneralPurpose, data: &str) -> Result<String, String> {
    // Standard decoding path: base64 -> gzip -> UTF-8 JSON
    // Client sends: gzip.compress(json.dumps(data).encode('utf-8')) -> base64.b64encode()

    const MAX_DECOMPRESSED_SIZE: u64 = 150 * 1024 * 1024; // 150 MB limit

    let trimmed = data.trim();

    // Decode base64
    let bytes = engine.decode(trimmed).map_err(|e| {
        let preview = preview_str(trimmed, 64);
        sentry::add_breadcrumb(sentry::Breadcrumb {
            category: Some("decode".into()),
            message: Some(format!(
                "base64 decode failed; len={}, preview='{}', err={}",
                trimmed.len(),
                preview,
                e
            )),
            level: sentry::Level::Warning,
            ..Default::default()
        });
        "Decoding error".to_string()
    })?;

    // Decompress gzip with size limit to prevent zip bombs
    let decoder = GzDecoder::new(&bytes[..]);
    let mut decoded_data = String::new();
    decoder
        .take(MAX_DECOMPRESSED_SIZE)
        .read_to_string(&mut decoded_data)
        .map_err(|e| {
            sentry::add_breadcrumb(sentry::Breadcrumb {
                category: Some("decode".into()),
                message: Some(format!(
                    "gzip decompress failed; compressed_size={}, err={}",
                    bytes.len(),
                    e
                )),
                level: sentry::Level::Warning,
                ..Default::default()
            });
            "Decompression error".to_string()
        })?;

    if decoded_data.len() as u64 >= MAX_DECOMPRESSED_SIZE {
        return Err("Decompressed data exceeds size limit".to_string());
    }

    Ok(decoded_data)
}

// Handler to submit card suggestions; runs background work on the Tokio runtime.
pub async fn process_card(
    auth_user: Option<AuthenticatedUser>,
    ClientIp(iip): ClientIp,
    State(state): State<Arc<AppState>>,
    deck: String,
) -> impl IntoResponse {
    let (tx, rx) = tokio::sync::oneshot::channel::<(StatusCode, String)>();
    let state_cloned = state.clone();
    let ip = iip.to_string();
    let authed_user_id = auth_user.map(|u| u.user_id);
    tokio::spawn(async move {
        let send = |pair: (StatusCode, String)| {
            let _ = tx.send(pair);
        };

        let decompressed_data = match decompress_data(&state_cloned.base64_engine, &deck) {
            Ok(s) => s,
            Err(e) => {
                // Invalid client payload is expected behavior - just breadcrumb, don't capture
                sentry::add_breadcrumb(sentry::Breadcrumb {
                    category: Some("decode".into()),
                    message: Some(format!(
                        "/submitCard decode failed: err={e}; ip={}; len={}",
                        ip,
                        deck.len(),
                    )),
                    level: sentry::Level::Info,
                    ..Default::default()
                });
                send((StatusCode::BAD_REQUEST, "Invalid data".to_string()));
                return;
            }
        };
        let info: structs::SubmitCardReq =
            if let Ok(data) = serde_json::from_str::<structs::SubmitCardReq>(&decompressed_data) {
                data
            } else {
                send((StatusCode::BAD_REQUEST, "Invalid data".to_string()));
                return;
            };

        if !validate_deck_hash(&info.remote_deck) {
            send((
                StatusCode::BAD_REQUEST,
                "Invalid deck hash format".to_string(),
            ));
            return;
        }

        let mut anki_deck = if let Ok(deck) = serde_json::from_str::<structs::AnkiDeck>(&info.deck)
        {
            deck
        } else {
            send((StatusCode::BAD_REQUEST, "Invalid deck data".to_string()));
            return;
        };

        let committing_user: Option<i32> = authed_user_id;
        let commit_id = if let Ok(val) = suggestion::create_new_commit(
            &state_cloned,
            info.rationale,
            &info.commit_text,
            &ip,
            committing_user,
        )
        .await
        {
            val
        } else {
            send((
                StatusCode::INTERNAL_SERVER_ERROR,
                "Internal Error occurred. Damn!".to_string(),
            ));
            return;
        };

        let is_owner_or_maintainer = match authed_user_id {
            Some(uid) => auth::is_deck_owner_or_maintainer(&state_cloned, uid, &info.remote_deck)
                .await
                .unwrap_or_default(),
            None => false,
        };
        let mut force_overwrite = false;
        if is_owner_or_maintainer {
            force_overwrite = info.force_overwrite;
        }

        let deck_path = if let Ok(val) = suggestion::fix_deck_name(
            &state_cloned,
            &info.deck_path,
            &info.new_name,
            &info.remote_deck,
        )
        .await
        {
            val
        } else {
            send((
                StatusCode::INTERNAL_SERVER_ERROR,
                "Invalid Deck Name".to_string(),
            ));
            return;
        };
        for deck in &mut anki_deck.children {
            suggestion::update_deck_names(deck).await;
        }

        let mut client: database::SharedConn = match state_cloned.db_pool.get_owned().await {
            Ok(pool) => pool,
            Err(err) => {
                sentry::capture_message(
                    &format!("process_card: Failed to get pool: {err}"),
                    sentry::Level::Error,
                );
                send((
                    StatusCode::INTERNAL_SERVER_ERROR,
                    r#"{ \"status\": 0, \"message\": \"Server Error. Please notify us! (752)\" }"#
                        .to_string(),
                ));
                return;
            }
        };

        let mut notetype_cache = HashMap::new();
        if let Err(error) = suggestion::sanity_check_notetypes(
            &client,
            &mut notetype_cache,
            &info.remote_deck,
            &anki_deck,
        )
        .await
        {
            send((
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Notetype Error: {error}"),
            ));
            return;
        }

        let (deck_id, owner) = match suggestion::sanity_check(
            &client,
            &info.remote_deck,
            &deck_path,
            commit_id,
        )
        .await
        {
            Ok((deck_id, owner)) => (deck_id, owner),
            Err(_error) => {
                // Expected case - user tried to submit to non-existent deck
                return send((StatusCode::UNPROCESSABLE_ENTITY, r"Deck not found. If this is a new subdeck, try to suggest the entire deck tree from the sideview.".to_owned()));
            }
        };

        let deck_tree: Vec<i64> = match client
            .query(
                "
            WITH RECURSIVE up_tree AS (
                SELECT id, parent
                FROM decks
                WHERE id = $1
                UNION ALL
                SELECT d.id, d.parent
                FROM decks d
                JOIN up_tree ut ON d.id = ut.parent
            ),
            down_tree AS (
                SELECT id, parent
                FROM up_tree
                WHERE parent IS NULL
                UNION ALL
                SELECT d.id, d.parent
                FROM decks d
                JOIN down_tree dt ON d.parent = dt.id
            )
            SELECT DISTINCT id
            FROM down_tree
            ",
                &[&deck_id.unwrap()],
            )
            .await
        {
            Ok(rows) => rows.iter().map(|row| row.get::<_, i64>(0)).collect(),
            Err(e) => {
                error::AppError::db_query("process_card", format!("Deck tree query failed: {e}"))
                    .with_context("deck_hash", info.remote_deck.clone())
                    .with_context("deck_id", format!("{deck_id:?}"))
                    .report_to_sentry();
                send((
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Internal Error".to_string(),
                ));
                return;
            }
        };

        match suggestion::make(
            &mut client,
            &info.remote_deck,
            &mut notetype_cache,
            &deck_path,
            &anki_deck,
            &ip,
            commit_id,
            force_overwrite,
            deck_id,
            owner,
            &deck_tree,
        )
        .await
        {
            Ok(_res) => {
                send((StatusCode::OK, "Success".to_string()));
                if let Some(target_deck_id) = deck_id {
                    let wh_state = Arc::clone(&state_cloned);
                    let wh_commit_text = info.commit_text;
                    let wh_deck_path = deck_path;
                    state_cloned.tasks.spawn(async move {
                        webhook::enqueue_suggestion_submitted(
                            &wh_state,
                            target_deck_id,
                            commit_id,
                            info.rationale,
                            &wh_commit_text,
                            &wh_deck_path,
                            committing_user,
                            false,
                            force_overwrite,
                        )
                        .await;
                    });
                }
            }
            Err(err) => {
                // Note processing failures are ALWAYS bugs - they shouldn't happen
                // The only "expected" errors are user-input validation which should be caught earlier
                let err_str = err.to_string();

                // Only skip expected user input errors (deck hash format, auth)
                let is_user_error = err_str.contains("Invalid deck hash")
                    || err_str.contains("unauthorized")
                    || err_str.contains("permission denied");

                if !is_user_error {
                    // This is a bug - note processing failed unexpectedly
                    error::AppError::bug(
                        "process_card/suggestion",
                        format!("Note processing failed: {err}"),
                    )
                    .with_context("deck_hash", info.remote_deck.clone())
                    .with_context("deck_path", deck_path.clone())
                    .with_context("commit_id", commit_id.to_string())
                    .with_context(
                        "error_type",
                        if err_str.contains("validation") {
                            "validation"
                        } else if err_str.contains("duplicate") {
                            "duplicate"
                        } else {
                            "unknown"
                        },
                    )
                    .report_to_sentry();
                }
                send((StatusCode::UNPROCESSABLE_ENTITY, err.to_string()));
            }
        }
    });

    match rx.await {
        Ok(pair) => pair,
        Err(_) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Internal Error".to_string(),
        ),
    }
}
async fn post_login(
    State(db_state): State<Arc<AppState>>,
    Json(form): Json<auth::Login>,
) -> impl IntoResponse {
    match auth::login(&db_state, &form).await {
        Ok(res) => {
            let json = serde_json::to_string(&res).unwrap();
            (StatusCode::OK, json)
        }
        Err(error) => {
            // Auth failures are expected behavior, not server errors
            (StatusCode::UNAUTHORIZED, error)
        }
    }
}

pub async fn remove_token(
    auth_user: AuthenticatedUser,
    State(db_state): State<Arc<AppState>>,
) -> impl IntoResponse {
    match auth::remove_token_by_hash(&db_state, &auth_user.token_hash).await {
        Ok(res) => (StatusCode::OK, res),
        Err(_error) => {
            // Token not found or already removed - expected behavior
            (StatusCode::NOT_FOUND, "Token not found".to_string())
        }
    }
}

pub async fn upload_deck_stats(
    auth_user: AuthenticatedUser,
    State(state): State<Arc<AppState>>,
    deck: String,
) -> impl IntoResponse {
    let decompressed_data = match decompress_data(&state.base64_engine, &deck) {
        Ok(s) => s,
        Err(e) => {
            // Invalid client payload is expected behavior - just breadcrumb, don't capture
            sentry::add_breadcrumb(sentry::Breadcrumb {
                category: Some("decode".into()),
                message: Some(format!(
                    "/UploadDeckStats decode failed: err={e}; len={}",
                    deck.len(),
                )),
                level: sentry::Level::Info,
                ..Default::default()
            });
            return (StatusCode::BAD_REQUEST, "Invalid data".to_string());
        }
    };
    let info: structs::StatsInfo = match serde_json::from_str(&decompressed_data) {
        Ok(data) => data,
        Err(_) => return (StatusCode::BAD_REQUEST, "Invalid data".to_string()),
    };

    if !validate_deck_hash(&info.deck_hash) {
        return (
            StatusCode::BAD_REQUEST,
            "Invalid deck hash format".to_string(),
        );
    }

    // Below the configured floor the upload is dropped, not rejected: an old add-on
    // cannot act on an error, and refusing would stop a user sharing anything at all.
    // The floor is 0 by default, so this is inert until it is deliberately raised.
    let consent_version = info.consent_version.unwrap_or(0);
    if state.min_consent_version > 0 && consent_version < state.min_consent_version {
        tracing::warn!(
            user_id = auth_user.user_id,
            deck_hash = %info.deck_hash,
            consent_version,
            min_consent_version = state.min_consent_version,
            "Dropped deck stats upload below the minimum consent version"
        );
        return (StatusCode::OK, "Thanks for sharing!".to_string());
    }

    let user_hash = match auth::get_user_hash_by_user_id(&state, auth_user.user_id).await {
        Ok(hash) => hash,
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not resolve user".to_string(),
            )
        }
    };

    let db_state_clone = Arc::clone(&state);
    let deck_hash_for_error = info.deck_hash.clone();

    state.tasks.spawn(async move {
        match stats::new(&db_state_clone, info, user_hash).await {
            Ok(()) => {}
            Err(err) => {
                error::AppError::operational(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "upload_deck_stats",
                    "Stats upload failed",
                    format!("Stats insertion error: {err}"),
                )
                .with_context("deck_hash", deck_hash_for_error)
                .report_to_sentry();
            }
        }
    });

    (StatusCode::OK, "Thanks for sharing!".to_string())
}

pub async fn delete_deck_stats(
    auth_user: AuthenticatedUser,
    State(state): State<Arc<AppState>>,
    body: String,
) -> impl IntoResponse {
    let request: structs::DeleteDeckStatsRequest = match serde_json::from_str(&body) {
        Ok(request) => request,
        Err(_) => {
            return error::AppError::bad_request("delete_deck_stats", "Invalid request body")
                .into_response();
        }
    };

    let deck_hash = request.deck_hash.trim();
    if deck_hash.is_empty() {
        return error::AppError::bad_request("delete_deck_stats", "Missing deck_hash")
            .into_response();
    }

    // The hash is deliberately not format-checked: a hash that names no deck the
    // caller has data in is "nothing to delete", not a client error.
    match erasure::schedule(&state, auth_user.user_id, deck_hash).await {
        Ok(erasure::ScheduleOutcome::NothingToDelete) => (
            StatusCode::OK,
            Json(structs::ErasureStatusResponse {
                status: "nothing_to_delete",
            }),
        )
            .into_response(),
        Ok(erasure::ScheduleOutcome::Scheduled) => {
            // The job row is committed at this point. Nudging the worker is only an
            // optimisation; the periodic tick would find the row regardless.
            let worker_state = Arc::clone(&state);
            state.tasks.spawn(async move {
                erasure::process_pending_jobs(&worker_state).await;
            });
            (
                StatusCode::ACCEPTED,
                Json(structs::ErasureStatusResponse {
                    status: "scheduled",
                }),
            )
                .into_response()
        }
        Err(err) => err.into_response(),
    }
}

pub async fn confirm_media_bulk_async(
    _auth_user: AuthenticatedUser,
    State(state): State<Arc<AppState>>,
    Json(req): Json<structs::MediaBulkConfirmRequest>,
) -> impl IntoResponse {
    // we handle the confirmation in a seperate thread, so the user doesn't have to wait for it to finish, lacking information on which files failed to upload, trading off speed for user experience
    let state_copy = state.clone();
    state.tasks.spawn(async move {
        match media_manager::confirm_media_bulk_upload(state_copy, req).await {
            Ok(_) => {}
            Err(err) => {
                // Media confirmation failure is a bug worth investigating
                error::AppError::bug(
                    "confirm_media_bulk",
                    format!("Media bulk confirm failed: {err:?}"),
                )
                .report_to_sentry();
            }
        }
    });
    (StatusCode::OK, "Thanks for sharing!".to_string())
}

pub async fn check_for_update(
    ClientIp(_iip): ClientIp,
    State(state): State<Arc<AppState>>,
    // Optional: released clients call this without a token, and it must keep working for them.
    auth_user: Option<AuthenticatedUser>,
    Json(input): Json<HashMap<String, structs::UpdateInfo>>,
) -> impl IntoResponse {
    let mut responses: Vec<Value> = Vec::with_capacity(input.iter().len());

    if input.len() > 50 {
        return (StatusCode::BAD_REQUEST, "Too many deck entries".to_string());
    }

    // if there is just one entry and its not a valid deck hash, return bad request
    if input.len() == 1 {
        let only_key = input.keys().next().unwrap();
        if !validate_deck_hash(only_key) {
            return (StatusCode::BAD_REQUEST, "Invalid deck key".to_string());
        }
    }

    for (deck_hash, update_info) in &input {
        if !validate_deck_hash(deck_hash) {
            continue;
        }
        if cache_manager::is_cache_bootstrap_timestamp(&update_info.timestamp) {
            match cache_manager::fetch_cache_bootstrap_response(&state, deck_hash).await {
                Ok(value) => {
                    responses.push(value);
                    continue;
                }
                Err(err) => {
                    sentry::add_breadcrumb(sentry::Breadcrumb {
                        category: Some("cache".into()),
                        message: Some(format!(
                            "cache bootstrap unavailable, falling back to legacy path: deck_hash={deck_hash}; err={err}"
                        )),
                        level: sentry::Level::Warning,
                        ..Default::default()
                    });
                    // Fall back to legacy cache file based approach before pulling live data.
                }
            }
            // Check if the result is already cached
            let file_name = format!("{deck_hash}.json");
            let json_data = read_cached_json(&file_name);

            if let Some(data) = json_data {
                match decompress_data(&state.base64_engine, &data) {
                    Ok(mut decompressed_data) => {
                        // See note: cached format is a single-entry map; strip brackets
                        if !decompressed_data.is_empty() {
                            decompressed_data.pop();
                        }
                        if !decompressed_data.is_empty() {
                            decompressed_data.remove(0);
                        }
                        match serde_json::from_str::<Value>(&decompressed_data) {
                            Ok(json) => {
                                responses.push(json);
                                continue;
                            }
                            Err(e) => {
                                sentry::add_breadcrumb(sentry::Breadcrumb {
                                    category: Some("decode".into()),
                                    message: Some(format!("/pullChanges cached JSON parse failed after decode: deck_hash={deck_hash}; err={e}")),
                                    level: sentry::Level::Warning,
                                    ..Default::default()
                                });
                                // fallthrough to live pull
                            }
                        }
                    }
                    Err(e) => {
                        // If the cached file is plain JSON, try parsing it directly
                        let mut direct = data.clone();
                        if direct.trim_start().starts_with('[')
                            || direct.trim_start().starts_with('{')
                        {
                            if !direct.is_empty() {
                                direct.pop();
                            }
                            if !direct.is_empty() {
                                direct.remove(0);
                            }
                            match serde_json::from_str::<Value>(&direct) {
                                Ok(json) => {
                                    sentry::add_breadcrumb(sentry::Breadcrumb {
                                        category: Some("decode".into()),
                                        message: Some(format!("/pullChanges used plain JSON cache fallback: deck_hash={deck_hash}")),
                                        level: sentry::Level::Info,
                                        ..Default::default()
                                    });
                                    responses.push(json);
                                    continue;
                                }
                                Err(e2) => {
                                    sentry::add_breadcrumb(sentry::Breadcrumb {
                                        category: Some("decode".into()),
                                        message: Some(format!("/pullChanges cache decode failed and JSON fallback failed: deck_hash={deck_hash}; decode_err={e}; json_err={e2}; preview='{}'", preview_str(&data, 64))),
                                        level: sentry::Level::Warning,
                                        ..Default::default()
                                    });
                                }
                            }
                        } else {
                            sentry::add_breadcrumb(sentry::Breadcrumb {
                                category: Some("decode".into()),
                                message: Some(format!("/pullChanges cache decode failed: deck_hash={deck_hash}; err={e}; preview='{}'", preview_str(&data, 64))),
                                level: sentry::Level::Warning,
                                ..Default::default()
                            });
                        }
                        // fallthrough to live pull
                    }
                }
            }
        }

        match pull::pull_changes(&state, deck_hash, &update_info.timestamp).await {
            Ok(val) => match serde_json::to_value(val) {
                Ok(json) => responses.push(json),
                Err(err) => {
                    sentry::add_breadcrumb(sentry::Breadcrumb {
                        category: Some("encode".into()),
                        message: Some(format!(
                            "failed to serialize pull_changes response: deck_hash={deck_hash}; err={err}"
                        )),
                        level: sentry::Level::Error,
                        ..Default::default()
                    });
                }
            },
            Err(error) => {
                // The pull implementation returns a generic error when there are no updates
                // or the deck doesn't exist (message: "No deck found"). Treat this as
                // a non-fatal, expected case and skip logging it to Sentry to reduce noise.
                // And note to myself, refactor it ffs this is horrible practice
                let err_str = format!("{error}");
                if err_str.contains("No deck found") {
                    // silently ignore -- no changes for this deck
                } else {
                    sentry::add_breadcrumb(sentry::Breadcrumb {
                        category: Some("pull".into()),
                        message: Some(format!(
                            "pull_changes failed: deck_hash={deck_hash}; err={error}"
                        )),
                        level: sentry::Level::Warning,
                        ..Default::default()
                    });
                }
            }
        };
    }

    if let Some(auth_user) = auth_user {
        let deck_hashes: Vec<String> = input.keys().cloned().collect();
        // Spawned rather than awaited: this is the sync path, and a slow pool checkout or row lock
        // must not delay a pull that has already done its work. Not skipped when the pull returned
        // nothing, though — "active" means still syncing, and an up-to-date subscriber is exactly
        // who this counts.
        let state_clone = Arc::clone(&state);
        state.tasks.spawn(async move {
            if let Err(err) =
                contribution_stats::touch_last_synced(&state_clone, auth_user.user_id, &deck_hashes)
                    .await
            {
                tracing::warn!(error = %err, "Failed to record last_synced_at for synced decks");
            }
        });
    }

    let json_bytes = serde_json::to_vec(&responses).unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(&json_bytes).unwrap();
    let compressed_bytes = encoder.finish().unwrap();

    let encoded = state.base64_engine.encode(compressed_bytes);

    (StatusCode::OK, encoded)
}

/// Helper: Extract all note GUIDs recursively from a deck tree
fn extract_all_note_guids(deck: &structs::AnkiDeck) -> Vec<String> {
    let mut guids = Vec::new();

    // Add notes from current deck
    for note in &deck.notes {
        guids.push(note.guid.clone());
    }

    // Recursively add notes from children
    for child in &deck.children {
        guids.extend(extract_all_note_guids(child));
    }

    guids
}

pub async fn post_data(
    auth_user: AuthenticatedUser,
    ClientIp(iip): ClientIp,
    State(state): State<Arc<AppState>>,
    deck: String,
) -> impl IntoResponse {
    let decompressed_data = match decompress_data(&state.base64_engine, &deck) {
        Ok(s) => s,
        Err(e) => {
            // Invalid client payload is expected behavior - just breadcrumb, don't capture
            sentry::add_breadcrumb(sentry::Breadcrumb {
                category: Some("decode".into()),
                message: Some(format!(
                    "/createDeck decode failed: err={e}; ip={}; len={}",
                    iip,
                    deck.len(),
                )),
                level: sentry::Level::Info,
                ..Default::default()
            });
            return (StatusCode::BAD_REQUEST, "Invalid data".to_string());
        }
    };
    let info: structs::CreateDeckReq = match serde_json::from_str(&decompressed_data) {
        Ok(data) => data,
        Err(_) => return (StatusCode::BAD_REQUEST, "Invalid data".to_string()),
    };

    let owner_id = auth_user.user_id;

    let anki_deck = match serde_json::from_str::<structs::AnkiDeck>(&info.deck) {
        Ok(deck) => deck,
        Err(e) => {
            // Malformed client payload - expected behavior, just breadcrumb
            sentry::add_breadcrumb(sentry::Breadcrumb {
                category: Some("decode".into()),
                message: Some(format!("/createDeck AnkiDeck parse failed: {e}")),
                level: sentry::Level::Info,
                ..Default::default()
            });
            return (
                StatusCode::BAD_REQUEST,
                "Invalid Deck. Try again or contact support.".to_string(),
            );
        }
    };
    let ip = iip.to_string();

    let commit_text = String::new();
    let commit_id =
        match suggestion::create_new_commit(&state, 1, &commit_text, &ip, Some(owner_id)).await {
            Ok(val) => val,
            Err(err) => {
                error::AppError::db_query("createDeck/commit", &err)
                    .with_context("owner_hash", error::hash_pii(&owner_id.to_string()))
                    .report_to_sentry();
                return (
                    StatusCode::OK,
                    r#"{ "status": 0, "message": "An error occurred processing your request" }"#
                        .to_string(),
                );
            }
        };

    let mut client: database::SharedConn = match state.db_pool.get_owned().await {
        Ok(pool) => pool,
        Err(err) => {
            error::AppError::db_connection("createDeck", &err)
                .with_context("owner_hash", error::hash_pii(&owner_id.to_string()))
                .report_to_sentry();
            return (
                StatusCode::OK,
                r#"{ "status": 0, "message": "Server Error. Please notify us! (752)" }"#
                    .to_string(),
            );
        }
    };

    // Create the root deck synchronously to reserve the final deck hash before background work
    let (root_deck_id, deck_status) = match push::create_root_deck(&mut client, &anki_deck, owner_id, &ip, commit_id).await {
        Ok((id, hash)) => (id, hash),
        Err(_e) => return (StatusCode::OK, r#"{ "status": 0, "message": "Deck already exists. Please submit suggestions instead." }"#.to_string()),
    };

    // Create bulk operation entry in cache for coordination
    let bulk_operation_id = Uuid::new_v4();
    let bulk_info = database::BulkOperationInfo {
        deck_hash: deck_status.clone(),
        note_guids: extract_all_note_guids(&anki_deck),
        created_at: time::OffsetDateTime::now_utc(),
        note_insertion_done: false,
    };
    // Insert into cache
    {
        let mut cache = state.bulk_operations.write().await;
        cache.insert(bulk_operation_id, bulk_info);
    }

    // Clone state for the background task
    let state_clone = state.clone();
    state.tasks.spawn(async move {
        let deck_tree: Vec<i64> = Vec::new(); // The tree is yet to be created. This is a new deck
        let mut notetype_cache = HashMap::new();

        // Acquire DB connection inside the task to keep the future Send
        let mut client2: database::SharedConn = match state_clone.db_pool.get_owned().await {
            Ok(pool) => pool,
            Err(err) => {
                println!("Error getting pool in background task: {err}");
                state_clone
                    .bulk_operations
                    .write()
                    .await
                    .remove(&bulk_operation_id);
                return;
            }
        };

        // Fill notes and any child decks; root is already created above
        match push::unpack_deck_data(
            &mut client2,
            &anki_deck,
            &mut notetype_cache,
            owner_id,
            &ip,
            Some(root_deck_id),
            true,
            commit_id,
            &deck_tree,
        )
        .await
        {
            Ok(_success) => {
                if let Some(info) = state_clone
                    .bulk_operations
                    .write()
                    .await
                    .get_mut(&bulk_operation_id)
                {
                    info.note_insertion_done = true;
                }
            }
            Err(err) => {
                error::AppError::bug("createDeck/unpack", format!("Deck unpacking failed: {err}"))
                    .with_context("root_deck_id", root_deck_id.to_string())
                    .with_context("owner_hash", error::hash_pii(&owner_id.to_string()))
                    .with_context("commit_id", commit_id.to_string())
                    .with_context("bulk_operation_id", bulk_operation_id.to_string())
                    .report_to_sentry();
                // Clean up the bulk operation on failure
                state_clone
                    .bulk_operations
                    .write()
                    .await
                    .remove(&bulk_operation_id);
            }
        }
    });

    let response = format!(
        r#"{{ "status": 1, "message": "{deck_status}", "bulk_operation_id": "{bulk_operation_id}" }}"#
    );
    (StatusCode::OK, response)
}

pub async fn request_removal(
    auth_user: Option<AuthenticatedUser>,
    ClientIp(iip): ClientIp,
    State(db_state): State<Arc<AppState>>,
    Json(form): Json<structs::NoteRemovalReq>,
) -> impl IntoResponse {
    let info = form;

    if !validate_deck_hash(&info.remote_deck) {
        return (
            StatusCode::BAD_REQUEST,
            "Invalid deck hash format".to_string(),
        );
    }

    if info.note_guids.is_empty() {
        return (StatusCode::BAD_REQUEST, "No notes provided".to_string());
    }

    let ip = iip.to_string();

    let authed_user_id = auth_user.map(|u| u.user_id);

    let is_owner_or_maintainer = match authed_user_id {
        Some(uid) => auth::is_deck_owner_or_maintainer(&db_state, uid, &info.remote_deck)
            .await
            .unwrap_or_default(),
        None => false,
    };

    let mut force_overwrite = false;
    if is_owner_or_maintainer {
        force_overwrite = info.force_overwrite;
    }

    let committing_user: Option<i32> = authed_user_id;

    match note_removal::new(
        &db_state,
        info.note_guids,
        info.commit_text.clone(),
        info.remote_deck.clone(),
        ip,
        force_overwrite,
        committing_user,
    )
    .await
    {
        Ok((commit_id, deck_id, deck_path)) => {
            let wh_state = Arc::clone(&db_state);
            let wh_commit_text = info.commit_text;
            db_state.tasks.spawn(async move {
                webhook::enqueue_suggestion_submitted(
                    &wh_state,
                    deck_id,
                    commit_id,
                    11,
                    &wh_commit_text,
                    &deck_path,
                    committing_user,
                    true,
                    false,
                )
                .await;
            });
            (StatusCode::OK, "Success".to_string())
        }
        Err(err) => {
            // This is a real bug - note removal should work if inputs are valid
            error::AppError::bug("request_removal", format!("Note removal failed: {err}"))
                .with_context("deck_hash", info.remote_deck)
                .report_to_sentry();
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not create removal request.".to_string(),
            )
        }
    }
}

pub async fn check_deck_alive(
    State(db_state): State<Arc<AppState>>,
    Json(request): Json<structs::CheckDeckAliveRequest>,
) -> impl IntoResponse {
    let deck_hashes = request.deck_hashes;

    // Validate all deck hashes in the request
    for deck_hash in &deck_hashes {
        if !validate_deck_hash(deck_hash) {
            return (
                StatusCode::BAD_REQUEST,
                "Invalid deck hash format".to_string(),
            );
        }
    }

    match pull::check_deck_alive(&db_state, deck_hashes.clone()).await {
        Ok(res) => {
            let json = serde_json::to_string(&res).unwrap();
            (StatusCode::OK, json)
        }
        Err(err) => {
            error::AppError::db_query("check_deck_alive", &err)
                .with_context("deck_count", deck_hashes.len().to_string())
                .report_to_sentry();
            (StatusCode::INTERNAL_SERVER_ERROR, "Error".to_string())
        }
    }
}

fn accepts_gzip(headers: &HeaderMap) -> bool {
    for val in headers.get_all(header::ACCEPT_ENCODING) {
        let Ok(s) = val.to_str() else { continue };
        for part in s.split(',') {
            let mut items = part.split(';');
            let coding = items.next().unwrap_or("").trim();
            if coding.eq_ignore_ascii_case("gzip") {
                let mut is_zero_q = false;
                for param in items {
                    let param = param.trim();
                    if let Some(q_val) = param
                        .strip_prefix("q=")
                        .or_else(|| param.strip_prefix("Q="))
                    {
                        let q_val = q_val.trim();
                        if q_val == "0" || q_val == "0.0" || q_val == "0.00" || q_val == "0.000" {
                            is_zero_q = true;
                            break;
                        }
                    }
                }
                if !is_zero_q {
                    return true;
                }
            }
        }
    }
    false
}

fn encode_json_response(
    headers: &HeaderMap,
    json_bytes: Vec<u8>,
) -> Result<Response, std::io::Error> {
    if accepts_gzip(headers) {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
        encoder.write_all(&json_bytes)?;
        let compressed = encoder.finish()?;

        Ok(Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::CONTENT_ENCODING, "gzip")
            .header(header::VARY, "Accept-Encoding")
            .body(axum::body::Body::from(compressed))
            .expect("valid response builder"))
    } else {
        Ok(Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::VARY, "Accept-Encoding")
            .body(axum::body::Body::from(json_bytes))
            .expect("valid response builder"))
    }
}

pub async fn get_deck_note_guids(
    State(state): State<Arc<AppState>>,
    _auth_user: AuthenticatedUser,
    headers: HeaderMap,
    Json(req): Json<structs::GetDeckNoteGuidsRequest>,
) -> impl IntoResponse {
    if req.deck_hashes.len() > 50 {
        return (StatusCode::BAD_REQUEST, "Too many deck entries".to_string()).into_response();
    }

    if req.deck_hashes.is_empty() {
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "application/json")
            .body(axum::body::Body::from("{}"))
            .expect("valid response builder");
    }

    for deck_hash in &req.deck_hashes {
        if !validate_deck_hash(deck_hash) {
            return (
                StatusCode::BAD_REQUEST,
                "Invalid deck hash format".to_string(),
            )
                .into_response();
        }
    }

    match pull::get_deck_note_guids(&state, &req.deck_hashes).await {
        Ok(res) => {
            let json_bytes = match serde_json::to_vec(&res) {
                Ok(bytes) => bytes,
                Err(err) => {
                    error::AppError::bug(
                        "get_deck_note_guids",
                        format!("Serialization error: {err}"),
                    )
                    .report_to_sentry();
                    return (StatusCode::INTERNAL_SERVER_ERROR, "Error".to_string())
                        .into_response();
                }
            };

            match encode_json_response(&headers, json_bytes) {
                Ok(response) => response,
                Err(err) => {
                    error::AppError::bug(
                        "get_deck_note_guids",
                        format!("Compression error: {err}"),
                    )
                    .report_to_sentry();
                    (StatusCode::INTERNAL_SERVER_ERROR, "Error".to_string()).into_response()
                }
            }
        }
        Err(err) => {
            error::AppError::db_query("get_deck_note_guids", &err)
                .with_context("deck_count", req.deck_hashes.len().to_string())
                .report_to_sentry();
            (StatusCode::INTERNAL_SERVER_ERROR, "Error".to_string()).into_response()
        }
    }
}

pub async fn add_subscription(
    auth_user: AuthenticatedUser,
    State(db_state): State<Arc<AppState>>,
    Json(request): Json<structs::SubscriptionRequest>,
) -> impl IntoResponse {
    if !validate_deck_hash(&request.deck_hash) {
        return (
            StatusCode::BAD_REQUEST,
            "Invalid deck hash format".to_string(),
        );
    }

    // Derive user_hash from authenticated user
    let username = match auth::get_username_by_user_id(&db_state, auth_user.user_id).await {
        Ok(u) => u,
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not resolve user".to_string(),
            )
        }
    };
    let user_hash = {
        let mut hasher = Sha256::new();
        hasher.update(username.as_bytes());
        encode(hasher.finalize())
    };

    let deck_hash = request.deck_hash;
    match subscription::add(&db_state, deck_hash.clone(), user_hash).await {
        Ok(inserted) => {
            if inserted {
                let wh_state = Arc::clone(&db_state);
                db_state.tasks.spawn(async move {
                    webhook::check_and_enqueue_subscriber_milestone(&wh_state, &deck_hash).await;
                });
            }
            (StatusCode::OK, "()".to_string())
        }
        Err(error) => {
            // Subscription failures are usually duplicate entries or invalid deck - expected
            error::log_expected(
                "add_subscription",
                StatusCode::UNPROCESSABLE_ENTITY,
                &error.to_string(),
            );
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                "Could not add subscription".to_string(),
            )
        }
    }
}
pub async fn remove_subscription(
    auth_user: AuthenticatedUser,
    State(db_state): State<Arc<AppState>>,
    Json(request): Json<structs::SubscriptionRequest>,
) -> impl IntoResponse {
    if !validate_deck_hash(&request.deck_hash) {
        return (
            StatusCode::BAD_REQUEST,
            "Invalid deck hash format".to_string(),
        );
    }

    // Derive user_hash from authenticated user
    let username = match auth::get_username_by_user_id(&db_state, auth_user.user_id).await {
        Ok(u) => u,
        Err(_) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not resolve user".to_string(),
            )
        }
    };
    let user_hash = {
        let mut hasher = Sha256::new();
        hasher.update(username.as_bytes());
        encode(hasher.finalize())
    };

    let deck_hash = request.deck_hash;
    match subscription::remove(&db_state, deck_hash, user_hash).await {
        Ok(res) => (StatusCode::OK, format!("{res:?}")),
        Err(error) => {
            // Subscription not found - expected behavior
            error::log_expected(
                "remove_subscription",
                StatusCode::NOT_FOUND,
                &error.to_string(),
            );
            (StatusCode::NOT_FOUND, "Subscription not found".to_string())
        }
    }
}

pub async fn get_deck_timestamp(
    State(db_state): State<Arc<AppState>>,
    Path(deck_hash): Path<String>,
) -> impl IntoResponse {
    if !validate_deck_hash(&deck_hash) {
        return (
            StatusCode::BAD_REQUEST,
            "Invalid deck hash format".to_string(),
        );
    }

    match pull::get_deck_last_update_unix(&db_state, &deck_hash).await {
        Ok(res) => (StatusCode::OK, format!("{res}")),
        Err(err) => {
            // Deck not found is expected, other errors are bugs
            let err_str = err.to_string();
            if err_str.contains("not found") || err_str.contains("No deck") {
                error::log_expected("get_deck_timestamp", StatusCode::NOT_FOUND, &err_str);
            } else {
                error::AppError::db_query("get_deck_timestamp", &err)
                    .with_context("deck_hash", deck_hash.clone())
                    .report_to_sentry();
            }
            (StatusCode::INTERNAL_SERVER_ERROR, "0.0".to_string())
        }
    }
}

pub async fn submit_changelog(
    auth_user: AuthenticatedUser,
    State(db_state): State<Arc<AppState>>,
    Json(changelog_data): Json<structs::SubmitChangelog>,
) -> impl IntoResponse {
    if !validate_deck_hash(&changelog_data.deck_hash) {
        return (
            StatusCode::BAD_REQUEST,
            "Invalid deck hash format".to_string(),
        );
    }

    // check if they are authorized to add a changelog message to this deck
    let is_authorized =
        auth::is_deck_owner_or_maintainer(&db_state, auth_user.user_id, &changelog_data.deck_hash)
            .await
            .unwrap_or_default();
    if !is_authorized {
        return (
            StatusCode::UNAUTHORIZED,
            "You are not authorized to add a changelog message to this deck".to_string(),
        );
    }

    match changelog::insert_new_changelog(
        &db_state,
        &changelog_data.deck_hash,
        &changelog_data.changelog,
    )
    .await
    {
        Ok(_res) => {
            let wh_state = Arc::clone(&db_state);
            let wh_deck_hash = changelog_data.deck_hash;
            let wh_msg = changelog_data.changelog;
            let uid = auth_user.user_id;
            db_state.tasks.spawn(async move {
                webhook::enqueue_changelog_published(&wh_state, &wh_deck_hash, uid, &wh_msg).await;
            });
            (
                StatusCode::OK,
                "Changelog published successfully!".to_string(),
            )
        }
        Err(err) => {
            // This is a real bug if it fails - the user is authorized
            error::AppError::bug(
                "submit_changelog",
                format!("Changelog insert failed: {err}"),
            )
            .with_context("deck_hash", changelog_data.deck_hash.clone())
            .report_to_sentry();
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "An error occurred while publishing the changelog.".to_string(),
            )
        }
    }
}

pub async fn check_user_token(
    auth_user: Option<AuthenticatedUser>,
    State(_db_state): State<Arc<AppState>>,
) -> impl IntoResponse {
    // If the extractor succeeded, the token is valid
    let res = auth_user.is_some();
    (StatusCode::OK, serde_json::to_string(&res).unwrap())
}

pub async fn get_user_hash_from_token(
    auth_user: AuthenticatedUser,
    State(db_state): State<Arc<AppState>>,
) -> impl IntoResponse {
    match auth::get_username_by_user_id(&db_state, auth_user.user_id).await {
        Ok(username) => {
            let mut hasher = Sha256::new();
            hasher.update(username.as_bytes());
            let hashed = encode(hasher.finalize());
            (StatusCode::OK, serde_json::to_string(&hashed).unwrap())
        }
        Err(err) => {
            error::log_expected(
                "get_user_hash_from_token",
                StatusCode::INTERNAL_SERVER_ERROR,
                &err.to_string(),
            );
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not resolve user".to_string(),
            )
        }
    }
}

pub async fn refresh_auth_token(
    State(db_state): State<Arc<AppState>>,
    Json(refresh_req): Json<auth::TokenRefresh>,
) -> impl IntoResponse {
    match auth::refresh_token(&db_state, &refresh_req).await {
        Ok(res) => {
            let json = serde_json::to_string(&res).unwrap();
            (StatusCode::OK, json)
        }
        Err(error) => {
            if error != "Invalid or expired refresh token" {
                println!("Error occurred: {error}");
            }
            (StatusCode::UNAUTHORIZED, "Error".to_string())
        }
    }
}

#[derive(serde::Deserialize)]
struct NotificationHistoryQuery {
    offset: Option<i64>,
    limit: Option<i64>,
}

async fn api_get_notifications(
    auth_user: AuthenticatedUser,
    State(db_state): State<Arc<AppState>>,
) -> impl IntoResponse {
    match notifications::get_unread_grouped(&db_state, auth_user.user_id).await {
        Ok(payload) => (StatusCode::OK, Json(payload)).into_response(),
        Err(err) => {
            error::log_expected(
                "api_get_notifications",
                StatusCode::INTERNAL_SERVER_ERROR,
                &err,
            );
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": "Failed to fetch notifications"})),
            )
                .into_response()
        }
    }
}

async fn api_get_my_impact_stats(
    auth_user: AuthenticatedUser,
    State(db_state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let user_hash = match auth::get_user_hash_by_user_id(&db_state, auth_user.user_id).await {
        Ok(user_hash) => user_hash,
        Err(err) => {
            error::log_expected(
                "api_get_my_impact_stats",
                StatusCode::INTERNAL_SERVER_ERROR,
                &err.to_string(),
            );
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": "Could not resolve user"})),
            )
                .into_response();
        }
    };

    match contribution_stats::get_my_impact(&db_state, auth_user.user_id, &user_hash).await {
        Ok(payload) => (StatusCode::OK, Json(payload)).into_response(),
        Err(err) => {
            error::log_expected(
                "api_get_my_impact_stats",
                StatusCode::INTERNAL_SERVER_ERROR,
                &err.to_string(),
            );
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": "Failed to fetch impact statistics"})),
            )
                .into_response()
        }
    }
}

async fn api_get_notifications_history(
    auth_user: AuthenticatedUser,
    State(db_state): State<Arc<AppState>>,
    Query(params): Query<NotificationHistoryQuery>,
) -> impl IntoResponse {
    let offset = params.offset.unwrap_or(0).max(0);
    let limit = params.limit.unwrap_or(50).clamp(1, 200);

    match notifications::get_history(&db_state, auth_user.user_id, offset, limit).await {
        Ok(payload) => (StatusCode::OK, Json(payload)).into_response(),
        Err(err) => {
            error::log_expected(
                "api_get_notifications_history",
                StatusCode::INTERNAL_SERVER_ERROR,
                &err,
            );
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": "Failed to fetch notification history"})),
            )
                .into_response()
        }
    }
}

async fn api_mark_notifications_read(
    auth_user: AuthenticatedUser,
    State(db_state): State<Arc<AppState>>,
    Json(payload): Json<structs::NotificationMarkReadRequest>,
) -> impl IntoResponse {
    if payload.ids.len() > notifications::MAX_MARK_READ_IDS {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": format!("Too many IDs (max {})", notifications::MAX_MARK_READ_IDS)})),
        )
            .into_response();
    }
    match notifications::mark_read(&db_state, auth_user.user_id, &payload.ids).await {
        Ok(updated) => {
            let body = structs::NotificationMarkReadResponse { updated };
            (StatusCode::OK, Json(body)).into_response()
        }
        Err(err) => {
            error::log_expected(
                "api_mark_notifications_read",
                StatusCode::INTERNAL_SERVER_ERROR,
                &err,
            );
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": "Failed to mark notifications"})),
            )
                .into_response()
        }
    }
}

async fn api_get_commit_snapshot(
    auth_user: AuthenticatedUser,
    State(db_state): State<Arc<AppState>>,
    Path(commit_id): Path<i32>,
) -> impl IntoResponse {
    match notifications::get_commit_snapshot(&db_state, commit_id, auth_user.user_id).await {
        Ok(payload) => (StatusCode::OK, Json(payload)).into_response(),
        Err(err) => {
            if err == "Commit not found" {
                return (
                    StatusCode::NOT_FOUND,
                    Json(serde_json::json!({"error": "Commit not found"})),
                )
                    .into_response();
            }
            error::log_expected(
                "api_get_commit_snapshot",
                StatusCode::INTERNAL_SERVER_ERROR,
                &err,
            );
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": "Failed to fetch commit snapshot"})),
            )
                .into_response()
        }
    }
}

async fn get_protected_fields_from_deck(
    State(db_state): State<Arc<AppState>>,
    Path(deck_hash): Path<String>,
) -> impl IntoResponse {
    if !validate_deck_hash(&deck_hash) {
        return (
            StatusCode::BAD_REQUEST,
            "Invalid deck hash format".to_string(),
        );
    }

    let client = db_state
        .db_pool
        .get_owned()
        .await
        .map_err(|e| {
            println!("Error getting pool: {e}");
            (StatusCode::INTERNAL_SERVER_ERROR, "Error".to_string())
        })
        .unwrap();
    let quer = notetypes::pull_protected_fields(&client, &deck_hash)
        .await
        .unwrap_or_default();
    (StatusCode::OK, serde_json::to_string(&quer).unwrap())
}

async fn resolve_note_for_review(
    State(db_state): State<Arc<AppState>>,
    Json(req): Json<structs::ReviewNoteRequest>,
) -> impl IntoResponse {
    if !validate_deck_hash(&req.deck_hash) {
        return (
            StatusCode::BAD_REQUEST,
            "Invalid deck hash format".to_string(),
        )
            .into_response();
    }

    let client = match db_state.db_pool.get_owned().await {
        Ok(pool) => pool,
        Err(err) => {
            error::AppError::db_connection("resolve_note_for_review", &err)
                .with_context("deck_hash", req.deck_hash.clone())
                .with_context("guid", req.guid.clone())
                .report_to_sentry();
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Internal server error".to_string(),
            )
                .into_response();
        }
    };

    let rows = match client
        .query(
            "WITH RECURSIVE deck_tree AS (
                SELECT id, parent
                FROM decks
                WHERE human_hash = $1
                UNION ALL
                SELECT d.id, d.parent
                FROM decks d
                INNER JOIN deck_tree dt ON dt.id = d.parent
            )
            SELECT n.id
            FROM notes n
            INNER JOIN deck_tree dt ON n.deck = dt.id
            WHERE n.deleted = false AND n.guid = $2
            LIMIT 1",
            &[&req.deck_hash, &req.guid],
        )
        .await
    {
        Ok(rows) => rows,
        Err(err) => {
            error::AppError::db_query("resolve_note_for_review", &err)
                .with_context("deck_hash", req.deck_hash.clone())
                .with_context("guid", req.guid.clone())
                .report_to_sentry();
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Internal server error".to_string(),
            )
                .into_response();
        }
    };

    let note_id: i64 = match rows.first() {
        Some(row) => row.get(0),
        None => {
            return (
                StatusCode::NOT_FOUND,
                "Note not found in this deck".to_string(),
            )
                .into_response();
        }
    };

    let base_url = std::env::var("WEBSITE_BASE_URL")
        .unwrap_or_else(|_| "https://www.ankicollab.com".to_string());
    let redirect_url = format!("{base_url}/review/{note_id}");

    (
        StatusCode::OK,
        Json(serde_json::json!({"url": redirect_url})),
    )
        .into_response()
}

fn media_routes() -> Router<Arc<AppState>> {
    let media_api_ratelimit: u32 = std::env::var("MEDIA_API_RATE_LIMIT_PER_MINUTE")
        .expect("MEDIA_API_RATE_LIMIT_PER_MINUTE must be set")
        .parse()
        .expect("Rate limit must be a valid number");

    let base_router = Router::new()
        .route("/check/bulk", post(media_manager::check_media_bulk))
        .route("/confirm/bulk", post(confirm_media_bulk_async))
        .route("/manifest", post(media_manager::get_media_manifest))
        .route("/sanitize/svg", post(media_manager::sanitize_svg_batch))
        .route("/missing/{deck_hash}", get(get_all_deck_missing_media));

    // Allow disabling the HTTP governor by setting MEDIA_API_RATE_LIMIT_PER_MINUTE=0
    if media_api_ratelimit == 0 {
        return base_router;
    }

    let media_governor_conf = Arc::new(
        GovernorConfigBuilder::default()
            .per_second((f64::from(media_api_ratelimit) / 60.0) as u64)
            .burst_size(media_api_ratelimit / 2)
            .use_headers()
            .key_extractor(UserOrIpKeyExtractor)
            .finish()
            .unwrap(),
    );

    let governor_limiter = media_governor_conf.limiter().clone();
    let interval = Duration::from_mins(1);
    // background task to prune governor state
    std::thread::spawn(move || loop {
        std::thread::sleep(interval);
        governor_limiter.retain_recent();
    });

    base_router.layer(GovernorLayer::new(media_governor_conf))
}

const DEFAULT_BUCKET_SIZE_BYTES: u64 = 0;

async fn get_bucket_size(s3_client: &S3Client, s3_throttle: &S3Throttle, bucket: &str) -> u64 {
    let mut total_bytes: u64 = 0;
    let mut continuation_token: Option<String> = None;

    loop {
        let page = match s3_ops::list_objects_v2_with_client(
            s3_client,
            s3_throttle,
            bucket,
            None,
            continuation_token.clone(),
            None,
        )
        .await
        {
            Ok(p) => p,
            Err(err) => {
                println!("Error listing objects: {err:?}");
                return 0;
            }
        };

        let page_bytes = page
            .contents()
            .iter()
            .map(|obj| u64::try_from(obj.size.unwrap_or_default()).unwrap_or_default())
            .sum::<u64>();
        total_bytes = total_bytes.saturating_add(page_bytes);

        if page.is_truncated.unwrap_or(false) {
            continuation_token.clone_from(&page.next_continuation_token);
            if continuation_token.is_none() {
                println!("Paginator indicated truncation but no continuation token returned");
                break;
            }
        } else {
            break;
        }
    }

    println!(
        "Total bucket size in GB: {} GB",
        total_bytes / 1024 / 1024 / 1024
    );

    total_bytes
}

async fn get_all_deck_missing_media(
    _auth_user: AuthenticatedUser,
    State(state): State<Arc<AppState>>,
    Path(deck_hash): Path<String>,
) -> impl IntoResponse {
    if !validate_deck_hash(&deck_hash) {
        return (
            StatusCode::BAD_REQUEST,
            "Invalid deck hash format".to_string(),
        );
    }

    let client: database::SharedConn = match state.db_pool.get_owned().await {
        Ok(pool) => pool,
        Err(err) => {
            println!("Error getting pool: {err}");
            return (StatusCode::INTERNAL_SERVER_ERROR, "[]".to_string());
        }
    };

    // match auth::is_deck_owner_or_maintainer(&state, auth_user.user_id, &deck_hash).await {
    //     Ok(true) => {},
    //     _ => return (StatusCode::FORBIDDEN, "Not authorized".to_string()),
    // }

    let media_files = media_reference_manager::get_missing_media(&client, &deck_hash)
        .await
        .unwrap_or_else(|_| vec![]);

    let json = serde_json::to_string(&media_files).unwrap();
    (StatusCode::OK, json)
}

#[tokio::main]
async fn main() {
    dotenvy::dotenv().expect(
        "Expected .env file in the root directory containing the database connection string",
    );
    let _guard = sentry::init((
        env::var("SENTRY_URL").expect("SENTRY_URL must be set"),
        sentry::ClientOptions::new()
            .maybe_release(sentry::release_name!())
            .traces_sample_rate(0.0)
            .sample_rate(1.0)
            .auto_session_tracking(false)
            .max_breadcrumbs(50)
            .send_default_pii(false)
            .before_send(|mut event| {
                static LAST_ERRORS: std::sync::LazyLock<
                    std::sync::Mutex<std::collections::HashMap<String, std::time::Instant>>,
                > = std::sync::LazyLock::new(|| {
                    std::sync::Mutex::new(std::collections::HashMap::new())
                });

                if let Some(user) = &mut event.user {
                    user.ip_address = None;
                    user.email = None;
                    user.username = None;
                    if let Some(id) = &user.id {
                        if !id.starts_with("user_") && !id.starts_with("hash_") {
                            user.id = None;
                        }
                    }
                }

                // Create a unique key for this event based on message and level
                let event_key = format!(
                    "{}:{}:{}",
                    event.message.as_deref().unwrap_or(""),
                    event.level,
                    event.exception.values.first().map_or("", |e| e.ty.as_str())
                );

                let mut last_errors = LAST_ERRORS.lock().unwrap();
                let now = std::time::Instant::now();

                // Check if we've seen this error recently (within 60 seconds)
                if let Some(last_seen) = last_errors.get(&event_key) {
                    if now.duration_since(*last_seen).as_secs() < 60 {
                        // Drop this event - it's a duplicate within the rate limit window
                        return None;
                    }
                }

                // Update the last seen time
                last_errors.insert(event_key, now);

                // Clean up old entries (older than 5 minutes)
                last_errors.retain(|_, &mut v| now.duration_since(v).as_secs() < 300);

                Some(event)
            })
            // Sample breadcrumbs to reduce data volume
            .before_breadcrumb(|breadcrumb| {
                // Only keep 30% of breadcrumbs to reduce noise
                use std::collections::hash_map::RandomState;
                use std::hash::BuildHasher;

                if RandomState::new()
                    .hash_one(breadcrumb.message.as_ref().unwrap_or(&String::new()))
                    % 10
                    < 3
                {
                    Some(breadcrumb)
                } else {
                    None
                }
            }),
    ));

    let s3_access_key_id = std::env::var("S3_ACCESS_KEY_ID").expect("S3_ACCESS_KEY_ID must be set");
    let s3_secret_access_key =
        std::env::var("S3_SECRET_ACCESS_KEY").expect("S3_SECRET_ACCESS_KEY must be set");
    let s3_domain = std::env::var("S3_DOMAIN").expect("S3_DOMAIN must be set");
    let bucket_name = std::env::var("S3_BUCKET_NAME").expect("S3_BUCKET_NAME must be set");
    let media_base_url_value = std::env::var("MEDIA_BASE_URL").expect("MEDIA_BASE_URL must be set");
    let media_base_url = Arc::new(media_base_url_value);
    let media_token_secret =
        std::env::var("MEDIA_TOKEN_SECRET").expect("MEDIA_TOKEN_SECRET must be set");
    let media_upload_ttl_secs = std::env::var("MEDIA_UPLOAD_TOKEN_TTL_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(900);
    let media_download_ttl_secs = std::env::var("MEDIA_DOWNLOAD_TOKEN_TTL_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(900);

    let media_token_secret_bytes = media_token_secret.clone().into_bytes();
    let media_token_service = MediaTokenService::new(
        media_token_secret_bytes,
        Duration::from_secs(media_upload_ttl_secs),
        Duration::from_secs(media_download_ttl_secs),
    )
    .expect("Failed to initialize media token service");

    let cache_token_secret = std::env::var("CACHE_TOKEN_SECRET").unwrap_or(media_token_secret);
    let cache_token_service = cache_tokens::CacheTokenService::new(
        cache_token_secret.into_bytes(),
        cache_manager::deck_cache_token_ttl(),
    )
    .expect("Failed to initialize cache token service");

    let credentials = aws_sdk_s3::config::Credentials::new(
        s3_access_key_id,
        s3_secret_access_key,
        None,
        None,
        "s3-credentials",
    );

    let region_provider =
        aws_config::meta::region::RegionProviderChain::default_provider().or_else("eu-central-1"); // Europe (Frankfurt)
    let s3_config = aws_config::from_env()
        .region(region_provider)
        .credentials_provider(aws_sdk_s3::config::SharedCredentialsProvider::new(
            credentials,
        ))
        .endpoint_url(&s3_domain)
        .load()
        .await;

    let s3_service_config = aws_sdk_s3::config::Builder::from(&s3_config)
        .force_path_style(true) // Contabo is <special>
        .build();

    let s3_client = S3Client::from_conf(s3_service_config);

    // Shared S3 throttle to stay below provider-wide limits while keeping throughput high
    let s3_max_rps: u32 = std::env::var("S3_MAX_RPS")
        .ok()
        .and_then(|v| v.parse::<u32>().ok())
        .unwrap_or(220);
    let s3_max_concurrency: usize = std::env::var("S3_MAX_CONCURRENCY")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(48); // allow more in-flight while still bounded
    let s3_throttle = Arc::new(S3Throttle::new(s3_max_concurrency, s3_max_rps));

    let pool = database::establish_pool_connection()
        .await
        .expect("Failed to establish database connection pool");

    // Initialize rate limiter with a safe default so startup is not blocked by S3 listing.
    println!(
        "Initializing rate limiter with default bucket size estimate: {} GB",
        DEFAULT_BUCKET_SIZE_BYTES / 1024 / 1024 / 1024
    );
    let rate_limiter = RateLimiter::new(Arc::new(pool.clone()), DEFAULT_BUCKET_SIZE_BYTES);
    rate_limiter
        .load_user_quotas()
        .await
        .expect("Failed to load user quotas");

    let bucket_name_for_refresh = bucket_name.clone();
    let s3_client_for_refresh = s3_client.clone();
    let s3_throttle_for_refresh = s3_throttle.clone();
    let rate_limiter_for_refresh = rate_limiter.clone();
    tokio::spawn(async move {
        println!("Starting asynchronous S3 bucket size scan for rate limiter calibration...");
        let measured_bucket_size = get_bucket_size(
            &s3_client_for_refresh,
            s3_throttle_for_refresh.as_ref(),
            &bucket_name_for_refresh,
        )
        .await;
        rate_limiter_for_refresh.refresh_bucket_size(measured_bucket_size);
    });

    let min_consent_version: i32 = std::env::var("MIN_CONSENT_VERSION")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);

    let state = Arc::new(database::AppState {
        db_pool: Arc::new(pool),
        base64_engine: Arc::new(general_purpose::STANDARD),
        s3_client,
        rate_limiter,
        bulk_operations: Arc::new(RwLock::new(HashMap::new())),
        media_token_service: Arc::new(media_token_service),
        media_base_url: media_base_url.clone(),
        media_token_replay_cache: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
        cache_token_service: Arc::new(cache_token_service),
        cache_base_url: media_base_url.clone(),
        cache_token_replay_cache: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
        s3_throttle: s3_throttle.clone(),
        min_consent_version,
        tasks: TaskTracker::new(),
    });

    let run_startup_s3_cleanup = false; // <-- CHANGE TO true TO ENABLE STARTUP CLEANUP
    if run_startup_s3_cleanup {
        let is_dry_run = true; // <-- CHANGE TO false TO ENABLE DELETION
        let cleanup_state = state.clone();
        tokio::spawn(async move {
            println!("Starting cleanup job wrapper...");
            match media_manager::cleanup_orphaned_media_s3(cleanup_state, is_dry_run).await {
                Ok(deleted_count) => {
                    if is_dry_run {
                        println!(
                            "[DRY RUN] Orphaned media cleanup simulation completed successfully."
                        );
                    } else {
                        println!("Orphaned media cleanup completed successfully. Deleted {deleted_count} objects.");
                    }
                }
                Err(e) => {
                    println!("Orphaned media cleanup job failed: {e:?}");
                    // Implement alerting or specific failure handling here
                    // e.g., send notification to admin, increment metrics counter
                }
            }
            println!("Cleanup job wrapper finished.");
        });
    }

    // IP RAte limiter
    let standard_api_ratelimit: u32 = std::env::var("STANDARD_API_RATE_LIMIT_PER_MINUTE")
        .expect("STANDARD_API_RATE_LIMIT_PER_MINUTE must be set")
        .parse()
        .expect("Rate limit must be a valid number");

    let strict_api_ratelimit: u32 = std::env::var("STRICT_API_RATE_LIMIT_PER_MINUTE")
        .expect("STRICT_API_RATE_LIMIT_PER_MINUTE must be set")
        .parse()
        .expect("Rate limit must be a valid number");

    let standard_governor_conf = Arc::new(
        GovernorConfigBuilder::default()
            .per_second((f64::from(standard_api_ratelimit) / 60.0) as u64)
            .burst_size(standard_api_ratelimit / 2)
            .use_headers()
            .key_extractor(UserOrIpKeyExtractor)
            .finish()
            .unwrap(),
    );

    let strict_governor_conf = Arc::new(
        GovernorConfigBuilder::default()
            .per_second((f64::from(strict_api_ratelimit) / 60.0) as u64)
            .burst_size((f64::from(strict_api_ratelimit) / 30.0) as u32)
            .use_headers()
            .key_extractor(UserOrIpKeyExtractor)
            .finish()
            .unwrap(),
    );

    // Pairing gets a limiter of its own rather than borrowing the standard one.
    // Poll requests are unauthenticated, so the key is the client's IP and every
    // device behind one NAT shares a bucket; a poll every two seconds charged to the
    // shared budget would break pairing for exactly those networks. The poll token is
    // what actually protects the endpoint, so this limit only has to stop a flood.
    let pairing_governor_conf = Arc::new(
        GovernorConfigBuilder::default()
            .per_second(20)
            .burst_size(60)
            .use_headers()
            .key_extractor(UserOrIpKeyExtractor)
            .finish()
            .unwrap(),
    );

    // Asking for a code is a write, and anyone can trigger it without authenticating,
    // so it gets a budget sized for a person rather than for a poll: a device ever
    // needs one code, and a whole office behind a single address pairing at once still
    // fits. This limit is the only lever on that write - the expiry sweep bounds how
    // long a row lives, not how fast rows arrive.
    let pair_init_governor_conf = Arc::new(
        GovernorConfigBuilder::default()
            .per_second(1)
            .burst_size(5)
            .use_headers()
            .key_extractor(UserOrIpKeyExtractor)
            .finish()
            .unwrap(),
    );

    let pairing_governor_limiter = pairing_governor_conf.limiter().clone();
    let pair_init_governor_limiter = pair_init_governor_conf.limiter().clone();
    let strict_governor_limiter = strict_governor_conf.limiter().clone();
    let standard_governor_limiter = standard_governor_conf.limiter().clone();

    let interval = Duration::from_mins(1);
    // a separate background task to clean up
    std::thread::spawn(move || loop {
        std::thread::sleep(interval);
        strict_governor_limiter.retain_recent();
        standard_governor_limiter.retain_recent();
        pairing_governor_limiter.retain_recent();
        pair_init_governor_limiter.retain_recent();
    });

    // start media cleanup task
    media_manager::start_cleanup_task(state.clone());

    // resumes any erasure that was queued before this process started
    erasure::start_worker(state.clone());

    // start media token replay cache cleanup task
    media_proxy::start_token_cleanup_task(state.clone());

    // start bulk operations cache cleanup task
    let bulk_cache_cleanup_state = state.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval_at(
            tokio::time::Instant::now() + Duration::from_mins(5),
            Duration::from_mins(5),
        );

        loop {
            interval.tick().await;

            let now = time::OffsetDateTime::now_utc();
            let expiry_threshold = now - time::SignedDuration::hours(1); // Remove operations older than 1 hour

            let mut cache = bulk_cache_cleanup_state.bulk_operations.write().await;
            let mut to_remove = Vec::new();

            for (id, info) in cache.iter() {
                if info.created_at < expiry_threshold {
                    to_remove.push(*id);
                }
            }

            for id in to_remove {
                cache.remove(&id);
            }
        }
    });

    // Schedule periodic cleanup of expired tokens
    let cleanup_state = state.clone();
    tokio::spawn(async move {
        let mut interval =
            tokio::time::interval_at(next_utc_time_instant(3, 0), Duration::from_hours(24));
        loop {
            interval.tick().await;

            // Clean up expired tokens
            match auth::cleanup_expired_tokens(&cleanup_state).await {
                Ok(count) => {
                    if count > 0 {
                        println!("Cleaned up {count} expired tokens");
                    }
                }
                Err(e) => println!("Error cleaning up tokens: {e}"),
            }

            // Delete unused notetypes and refresh deck stats materialized view
            let client: database::SharedConn = match cleanup_state.db_pool.get_owned().await {
                Ok(pool) => pool,
                Err(err) => {
                    println!("Error getting pool: {err}");
                    continue;
                }
            };

            match notetypes::delete_unused_notetypes(&client).await {
                Ok(count) => {
                    println!("Deleted {count} unused notetypes");
                }
                Err(e) => println!("Error deleting unused notetypes: {e}"),
            }

            client
                .execute("REFRESH MATERIALIZED VIEW deck_stats", &[])
                .await
                .expect("Error executing large decks statement 2");

            match contribution_stats::snapshot_deck_subscribers(&client).await {
                Ok(rows) => {
                    if rows > 0 {
                        println!("Snapshotted subscriber counts for {rows} decks");
                    }
                }
                Err(err) => println!("Error snapshotting subscriber counts: {err}"),
            }

            client
                .execute(
                    "DELETE FROM login_logs WHERE occurred_at < now() - INTERVAL '90 days'",
                    &[],
                )
                .await
                .expect("Error executing large decks statement 2");

            match erasure::prune_finished(&client).await {
                Ok(0) => {}
                Ok(count) => println!("Pruned {count} finished erasure jobs"),
                Err(err) => println!("Error pruning finished erasure jobs: {err}"),
            }
        }
    });

    // Enable tracing.
    let env_filter = if cfg!(debug_assertions) {
        // Debug build
        tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
            format!(
                "{}=debug,tower_http=debug,axum=trace",
                env!("CARGO_CRATE_NAME")
            )
            .into()
        })
    } else {
        // Release build
        tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
            format!(
                "{}=info,tower_http=info,axum=info",
                env!("CARGO_CRATE_NAME")
            )
            .into()
        })
    };

    tracing_subscriber::registry()
        .with(env_filter)
        .with(tracing_subscriber::fmt::layer().without_time())
        .init();

    // Build our application with routes
    let basic_routes = Router::new()
        .route("/pullChanges", post(check_for_update))
        .route(
            "/createDeck",
            post(post_data).layer(axum::extract::DefaultBodyLimit::max(150 * 1024 * 1024)),
        ) // 150 MB for deck creation CAVE Change line 205 too MAX_DECOMPRESSED_SIZE
        .route(
            "/submitCard",
            post(process_card).layer(axum::extract::DefaultBodyLimit::max(100 * 1024 * 1024)),
        ) // 100 MB for card submission
        .route("/CheckDeckAlive", post(check_deck_alive))
        .route("/GetDeckNoteGuids", post(get_deck_note_guids))
        .route("/AddSubscription", post(add_subscription))
        .route("/RemoveSubscription", post(remove_subscription))
        .route("/GetDeckTimestamp/{deck_hash}", get(get_deck_timestamp))
        .route("/submitChangelog", post(submit_changelog))
        .route("/CreateDeckLink", post(create_deck_link))
        .route("/CreateNewNoteLink", post(create_note_links))
        .route(
            "/UploadDeckStats",
            post(upload_deck_stats).layer(axum::extract::DefaultBodyLimit::max(50 * 1024 * 1024)),
        ) // 50 MB for stats
        .route("/DeleteDeckStats", post(delete_deck_stats))
        .route("/requestRemoval", post(request_removal))
        .route("/GetNotifications", get(api_get_notifications))
        .route(
            "/GetNotificationsHistory",
            get(api_get_notifications_history),
        )
        .route("/MarkNotificationsRead", post(api_mark_notifications_read))
        .route("/GetMyImpactStats", get(api_get_my_impact_stats))
        .route(
            "/GetCommitSnapshot/{commit_id}",
            get(api_get_commit_snapshot),
        )
        .route(
            "/GetProtectedFields/{deck_hash}",
            get(get_protected_fields_from_deck),
        )
        .route("/ResolveNoteReview", post(resolve_note_for_review))
        .layer(GovernorLayer::new(standard_governor_conf));

    let auth_routes = Router::new()
        .route("/login", post(post_login))
        .route("/removeToken", post(remove_token))
        .route("/CheckUserToken", post(check_user_token))
        .route("/GetUserHashFromToken", post(get_user_hash_from_token))
        .route("/refreshToken", post(refresh_auth_token))
        .layer(GovernorLayer::new(strict_governor_conf));

    // Pairing: the addon asks for a code here and then polls for its approval, while
    // the website is what marks it approved. Both are unauthenticated by necessity,
    // because the client has no token yet - that is the point of the flow.
    //
    // Two routers because the calls are not alike. Poll is a read that only the holder
    // of an unguessable token can make; init is a write anyone can make. Giving them
    // one shared budget would mean either a poll limit too tight for a shared address
    // or a write limit too loose to be a limit at all.
    let pair_poll_routes = Router::new()
        .route("/pair/poll", post(pairing::post_pair_poll))
        .layer(GovernorLayer::new(pairing_governor_conf));

    let pair_init_routes = Router::new()
        .route("/pair/init", post(pairing::post_pair_init))
        .layer(GovernorLayer::new(pair_init_governor_conf));

    let media_routes = Router::new().nest("/media", media_routes());

    let app = Router::new()
        .merge(basic_routes)
        .merge(auth_routes)
        .merge(pair_poll_routes)
        .merge(pair_init_routes)
        .merge(media_routes)
        // standard rate limiting - applied to all routes EXCEPT media proxy
        .merge(media_proxy::routes().layer(axum::extract::DefaultBodyLimit::max(20 * 1024 * 1024)))
        .merge(cache_proxy::routes())
        .with_state(state.clone())
        .layer(axum::extract::DefaultBodyLimit::max(50 * 1024 * 1024)) // 50 MB default for all routes
        //.layer(axum::extract::DefaultBodyLimit::disable())
        .layer((
            TraceLayer::new_for_http()
                .on_request(())
                .on_response(())
                .on_failure(
                    |error: ServerErrorsFailureClass, latency: std::time::Duration, _span: &tracing::Span| {
                        match &error {
                            ServerErrorsFailureClass::StatusCode(code) => {
                                // 5xx errors that reach here are UNHANDLED - these are real bugs
                                // Note: Our handlers should return proper error types that report
                                // to Sentry themselves. This is a safety net for unexpected panics.
                                if code.is_server_error() {
                                    // This indicates an unhandled error path - a bug!
                                    sentry::with_scope(
                                        |scope| {
                                            scope.set_fingerprint(Some(&["unhandled_server_error", code.as_str()]));
                                            scope.set_tag("error_type", "unhandled_5xx");
                                            scope.set_tag("status_code", code.as_str());
                                            scope.set_extra("latency_ms", (latency.as_millis() as u64).into());
                                        },
                                        || {
                                            sentry::capture_message(
                                                &format!(
                                                    "UNHANDLED SERVER ERROR: {} - This error was not caught by handlers. \
                                                    Check for missing error handling or panic recovery. latency={}ms",
                                                    code, latency.as_millis()
                                                ),
                                                sentry::Level::Error,
                                            );
                                        },
                                    );
                                    tracing::error!(
                                        status = %code,
                                        latency_ms = %latency.as_millis(),
                                        "Unhandled server error - check error handling"
                                    );
                                }
                                // 4xx errors are expected (auth failures, bad requests, etc.) - don't report to Sentry
                            }
                            ServerErrorsFailureClass::Error(msg) => {
                                // Connection/protocol errors (client disconnect, etc.)
                                // These are usually not bugs, but we log them as warnings
                                let msg_str = msg.clone();

                                // Filter out expected connection issues
                                let is_expected = msg_str.contains("connection reset")
                                    || msg_str.contains("broken pipe")
                                    || msg_str.contains("connection closed")
                                    || msg_str.contains("client disconnect");

                                if !is_expected {
                                    sentry::with_scope(
                                        |scope| {
                                            scope.set_fingerprint(Some(&["protocol_error", &msg_str]));
                                            scope.set_tag("error_type", "protocol");
                                            scope.set_extra("latency_ms", (latency.as_millis() as u64).into());
                                        },
                                        || {
                                            sentry::capture_message(
                                                &format!("Protocol/connection error: {msg_str}"),
                                                sentry::Level::Warning,
                                            );
                                        },
                                    );
                                }
                                tracing::warn!(
                                    error = %msg,
                                    latency_ms = %latency.as_millis(),
                                    expected = is_expected,
                                    "Connection/protocol issue"
                                );
                            }
                        }
                    },
                ),
            // Graceful shutdown will wait for outstanding requests to complete. Add a timeout so
            // requests don't hang forever. Causes issues for streaming large decks that take more than 10secs to generate. hence i disabled it
            //TimeoutLayer::new(Duration::from_secs(10)),
        ))
        .layer(ClientIpSource::CfConnectingIp.into_extension());
    //.layer(ClientIpSource::ConnectInfo.into_extension());

    // run it
    let listener = tokio::net::TcpListener::bind(
        std::env::var("BIND_ADDRESS").unwrap_or_else(|_| "localhost:5555".to_string()),
    )
    .await
    .unwrap();
    println!("listening on {}", listener.local_addr().unwrap());
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_signal())
    .await
    .unwrap();

    state.tasks.close();
    state.tasks.wait().await;
}

async fn shutdown_signal() {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("failed to install signal handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
}

#[must_use]
pub(crate) fn duration_until_next_utc_hm(
    now: time::OffsetDateTime,
    hour: u8,
    minute: u8,
) -> std::time::Duration {
    let now_utc = now.to_offset(time::UtcOffset::UTC);
    let target_time = time::Time::from_hms(hour, minute, 0).expect("valid UTC hour and minute");
    let today_target = now_utc.replace_time(target_time);
    let next_target = if today_target > now_utc {
        today_target
    } else {
        today_target + time::SignedDuration::days(1)
    };
    (next_target - now_utc)
        .try_into()
        .expect("next_target is strictly after now")
}

#[must_use]
pub(crate) fn next_utc_time_instant(hour: u8, minute: u8) -> tokio::time::Instant {
    tokio::time::Instant::now()
        + duration_until_next_utc_hm(time::OffsetDateTime::now_utc(), hour, minute)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use time::{Date, Month, UtcOffset};

    #[test]
    fn test_duration_until_next_utc_hm_before_target() {
        // Current time: 01:15:00 UTC, target: 03:00 UTC -> 1 hour 45 minutes (6300 seconds)
        let now = Date::from_calendar_date(2026, Month::May, 10)
            .unwrap()
            .with_hms(1, 15, 0)
            .unwrap()
            .assume_utc();
        let duration = duration_until_next_utc_hm(now, 3, 0);
        assert_eq!(duration, Duration::from_mins(105));
    }

    #[test]
    fn test_duration_until_next_utc_hm_exact_match_returns_24h() {
        // Current time: exactly 03:00:00 UTC, target: 03:00 UTC -> exactly 24 hours
        let now = Date::from_calendar_date(2026, Month::May, 10)
            .unwrap()
            .with_hms(3, 0, 0)
            .unwrap()
            .assume_utc();
        let duration = duration_until_next_utc_hm(now, 3, 0);
        assert_eq!(duration, Duration::from_hours(24));
    }

    #[test]
    fn test_duration_until_next_utc_hm_after_target_with_seconds_offset() {
        // Current time: 03:00:15 UTC, target: 03:00 UTC -> 24 hours minus 15 seconds
        let now = Date::from_calendar_date(2026, Month::May, 10)
            .unwrap()
            .with_hms(3, 0, 15)
            .unwrap()
            .assume_utc();
        let duration = duration_until_next_utc_hm(now, 3, 0);
        assert_eq!(duration, Duration::from_secs(24 * 3600 - 15));

        // Current time: 15:30:45 UTC, target: 03:30 UTC -> next day at 03:30:00 UTC
        // 15:30:45 to 03:30:00 next day: 11h 59m 15s = (11 * 3600) + (59 * 60) + 15 = 43155s
        let now_after = Date::from_calendar_date(2026, Month::May, 10)
            .unwrap()
            .with_hms(15, 30, 45)
            .unwrap()
            .assume_utc();
        let duration_after = duration_until_next_utc_hm(now_after, 3, 30);
        assert_eq!(
            duration_after,
            Duration::from_secs(11 * 3600 + 59 * 60 + 15)
        );
    }

    #[test]
    fn test_duration_until_next_utc_hm_normalizes_non_utc_offset() {
        // 03:15:00+02:00 equals 01:15:00 UTC -> target 03:00 UTC is 105 minutes away
        let offset = UtcOffset::from_hms(2, 0, 0).unwrap();
        let now = Date::from_calendar_date(2026, Month::May, 10)
            .unwrap()
            .with_hms(3, 15, 0)
            .unwrap()
            .assume_offset(offset);
        let duration = duration_until_next_utc_hm(now, 3, 0);
        assert_eq!(duration, Duration::from_mins(105));
    }

    #[test]
    fn test_duration_until_next_utc_hm_accounts_for_subseconds() {
        // 03:00:00.500 UTC is past 03:00:00 UTC, so next target is 24h - 500ms away
        let now = Date::from_calendar_date(2026, Month::May, 10)
            .unwrap()
            .with_hms_milli(3, 0, 0, 500)
            .unwrap()
            .assume_utc();
        let duration = duration_until_next_utc_hm(now, 3, 0);
        assert_eq!(
            duration,
            Duration::from_hours(24) - Duration::from_millis(500)
        );
    }

    #[tokio::test]
    async fn test_task_tracker_close_wait_draining() {
        let tracker = tokio_util::task::TaskTracker::new();
        let counter = Arc::new(AtomicUsize::new(0));

        for _ in 0..5 {
            let counter_clone = Arc::clone(&counter);
            tracker.spawn(async move {
                tokio::time::sleep(Duration::from_millis(25)).await;
                counter_clone.fetch_add(1, Ordering::SeqCst);
            });
        }

        assert_eq!(counter.load(Ordering::SeqCst), 0);
        tracker.close();
        tracker.wait().await;
        assert_eq!(counter.load(Ordering::SeqCst), 5);
    }
}
