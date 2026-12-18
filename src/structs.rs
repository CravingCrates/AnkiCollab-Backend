use std::collections::HashMap;

use serde::{Deserialize, Deserializer, Serialize};

// Anki Structs from the json export
/* Notetypes */
#[derive(Deserialize, Serialize)]
pub struct NotetypeField {
    pub description: String,
    pub font: String,
    pub id: Option<i64>,
    pub name: String,
    pub ord: i32,
    //pub preventDeletion: bool,
    pub rtl: bool,
    pub size: i32,
    pub sticky: bool,
    pub tag: Option<i32>,
}

#[derive(Deserialize, Serialize)]
pub struct NotetypeTemplate {
    pub afmt: String,
    pub bafmt: String,
    pub bfont: String,
    pub bqfmt: String,
    pub bsize: i32,
    pub id: Option<i64>,
    pub name: String,
    pub ord: i32,
    pub qfmt: String,
}

#[derive(Deserialize, Serialize)]
pub struct CardRequirement {
    pub card_ord: i32,
    pub kind: String,
    pub field_ords: Vec<u32>,
}

#[derive(Deserialize, Serialize)]
pub struct Notetype {
    pub crowdanki_uuid: String,
    pub css: String,
    pub flds: Vec<NotetypeField>,
    #[serde(rename = "latexPost")]
    pub latex_post: String,
    #[serde(rename = "latexPre")]
    pub latex_pre: String,
    #[serde(rename = "latexsvg")]
    pub latex_svg: bool,
    pub name: String,
    #[serde(rename = "originalStockKind")]
    pub original_stock_kind: Option<i32>,
    pub req: Vec<CardRequirement>,
    pub sortf: i32,
    pub tmpls: Vec<NotetypeTemplate>,
    #[serde(rename = "type")]
    pub type_: i32,
}

/* Notes */
#[derive(Deserialize, Serialize)]
pub struct Note {
    pub id: i64,
    pub fields: Vec<String>,
    pub guid: String,
    pub note_model_uuid: String, // this string equals Notetype::crowdanki_uuid
    pub tags: Vec<String>,
}

/* Decks */
#[derive(Deserialize, Serialize)]
pub struct AnkiDeck {
    pub crowdanki_uuid: String,
    pub children: Vec<Self>,
    pub desc: String,
    pub name: String,
    pub note_models: Option<Vec<Notetype>>,
    pub notes: Vec<Note>,
}

#[derive(Deserialize, Serialize)]
pub struct UpdateInfo {
    pub timestamp: String,
}

#[derive(Serialize, Deserialize)]
pub struct NoteModelFieldInfo {
    pub id: i64,
    pub name: String,
    pub protected: bool,
}

#[derive(Serialize, Deserialize)]
pub struct NoteModel {
    pub id: i64,
    #[serde(default)]
    pub guid: String,
    pub fields: Vec<NoteModelFieldInfo>,
    pub name: String,
}

#[derive(Serialize, Deserialize)]
pub struct UpdateInfoResponse {
    pub protected_fields: Vec<NoteModel>,
    pub deck: AnkiDeck,
    pub changelog: String,
    pub deck_hash: String,
    pub optional_tags: Vec<String>,
    pub deleted_notes: Vec<String>,
    pub stats_enabled: bool,
}

#[derive(Deserialize, Serialize)]
pub struct CreateDeckReq {
    pub deck: String,
}

#[derive(Deserialize, Serialize)]
pub struct SubmitCardReq {
    pub remote_deck: String, // Hash of the deck
    pub deck_path: String,   // Path to the deck in Anki Format
    pub new_name: String, // Users can rename the top most deck. This helps us to keep track of the original name
    pub deck: String,     // JSON String of the actual deck content
    pub rationale: i32,   // Enum. See elsewhere
    pub commit_text: String, // (optional) additional info
    pub force_overwrite: bool,
}

#[derive(Deserialize, Serialize)]
pub struct NoteRemovalReq {
    pub remote_deck: String, // Topmost deck that contains all the notes with the guids. This is required because multiple decks might use a card
    pub note_guids: Vec<String>,
    pub commit_text: String,
    pub force_overwrite: bool,
}

#[derive(Deserialize, Serialize)]
pub struct SubmitChangelog {
    pub deck_hash: String,
    pub changelog: String,
}

#[derive(Deserialize)]
pub struct CheckDeckAliveRequest {
    pub deck_hashes: Vec<String>,
}

#[derive(Deserialize)]
pub struct GetDeckNoteGuidsRequest {
    pub deck_hashes: Vec<String>,
}

#[derive(Deserialize)]
pub struct SubscriptionRequest {
    pub deck_hash: String,
}

#[derive(Deserialize)]
pub struct NoteStatsInfo {
    pub retention: i32,
    pub reps: i32,
    pub lapses: i32,
}

type NoteReview = HashMap<String, NoteStatsInfo>; // HashMap<NoteGuid, NoteStatsInfo
type DeckReview = HashMap<String, NoteReview>; // HashMap<DeckName, NoteReview>

/// Consent wording the uploader agreed to.
///
/// Lenient on purpose. An older add-on omits the field, and a newer one may send
/// something this server does not understand. Anything that is not a positive
/// integer is treated as absent rather than rejected: failing the upload would
/// stop a user's contribution over a field that exists only for provenance.
#[derive(Deserialize)]
pub struct StatsInfo {
    #[serde(alias = "deckHash")]
    pub deck_hash: String,
    pub review_history: DeckReview,
    #[serde(
        default,
        alias = "consentVersion",
        deserialize_with = "lenient_consent_version"
    )]
    pub consent_version: Option<i32>,
}

fn lenient_consent_version<'de, D>(deserializer: D) -> Result<Option<i32>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<serde_json::Value>::deserialize(deserializer)?;
    Ok(value
        .and_then(|value| value.as_i64())
        .and_then(|version| i32::try_from(version).ok())
        .filter(|version| *version > 0))
}

/// Body of `POST /DeleteDeckStats`.
///
/// Deliberately only `deck_hash`. The account whose statistics are erased comes
/// from the bearer token, and serde ignores unknown fields, so a body carrying
/// `user_id` / `userId` / `username` cannot influence the outcome.
#[derive(Deserialize)]
pub struct DeleteDeckStatsRequest {
    #[serde(alias = "deckHash")]
    pub deck_hash: String,
}

#[derive(Serialize)]
pub struct ErasureStatusResponse {
    pub status: &'static str,
}

#[derive(Deserialize)]
pub struct ReviewNoteRequest {
    pub deck_hash: String,
    pub guid: String,
}

// Media management

#[derive(Debug, Serialize)]
pub struct MediaDownloadItem {
    pub filename: String,
    pub download_url: String,
}

#[derive(Debug, Deserialize)]
pub struct MediaManifestRequest {
    pub deck_hash: String,
    pub filenames: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct MediaManifestResponse {
    pub files: Vec<MediaDownloadItem>,
    pub file_count: i32,
    pub expires_at: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct MediaMissingFile {
    pub hash: String,
    pub note_id: i64,
    #[serde(default)]
    pub notetype_id: Option<i64>,
    pub filename: String,
    pub file_size: i64,
    #[serde(alias = "presigned_url")]
    pub upload_url: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct MediaBulkCheckResponse {
    pub existing_files: Vec<MediaExistingFile>,
    pub missing_files: Vec<MediaMissingFile>,
    pub failed_files: Vec<MediaFileInfo>,
    pub batch_id: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct MediaBulkConfirmRequest {
    pub batch_id: String,
    pub confirmed_files: Vec<String>, // List of file hashes that were uploaded
    pub bulk_operation_id: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct MediaBulkConfirmResponse {
    pub processed_files: Vec<MediaProcessedFile>,
}

#[derive(Debug, Serialize)]
pub struct MediaProcessedFile {
    pub hash: String,
    pub media_id: i64,
    pub success: bool,
    pub error: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct MediaBulkCheckRequest {
    pub deck_hash: String,
    pub files: Vec<MediaFileInfo>,
    pub bulk_operation_id: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct MediaFileInfo {
    pub hash: String,
    pub filename: String,
    #[serde(default)]
    pub note_guid: String,
    #[serde(default)]
    pub notetype_guid: Option<String>,
    pub file_size: i64,
}

#[derive(Debug, Serialize)]
pub struct MediaExistingFile {
    pub hash: String,
    pub media_id: i64,
}

// SVG sanitization structures
#[derive(Debug, Serialize, Deserialize)]
pub struct SvgFileItem {
    pub filename: String,
    pub content: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SvgSanitizeRequest {
    pub svg_files: Vec<SvgFileItem>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SanitizedSvgItem {
    pub filename: String,
    pub content: String,
    pub hash: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SvgSanitizeResponse {
    pub sanitized_files: Vec<SanitizedSvgItem>,
}

#[derive(Debug, Deserialize)]
pub struct CreateDeckLinkRequest {
    pub subscriber_deck_hash: String,
    pub base_deck_hash: String,
}

#[derive(Debug, Deserialize)]
pub struct CreateNewNoteLinkRequest {
    pub subscriber_deck_hash: String,
    pub base_deck_hash: String,
    pub note_guids: Vec<String>,
}

#[derive(Deserialize)]
pub struct LatestPointer {
    pub version_ts: String,
    pub manifest_key: String,
}

#[derive(Debug, Serialize)]
pub struct NotificationItem {
    pub id: i32,
    pub commit_id: i32,
    pub deck_id: i64,
    pub deck_name: String,
    pub status: String,
    pub reason: Option<String>,
    pub created_at: String,
    pub is_read: bool,
}

#[derive(Debug, Serialize)]
pub struct NotificationDeckGroup {
    pub deck_id: i64,
    pub deck_name: String,
    pub approved_count: i64,
    pub denied_count: i64,
    pub notifications: Vec<NotificationItem>,
}

#[derive(Debug, Serialize)]
pub struct NotificationUnreadResponse {
    pub unread_count: i64,
    pub groups: Vec<NotificationDeckGroup>,
}

#[derive(Debug, Serialize)]
pub struct NotificationHistoryResponse {
    pub total: i64,
    pub offset: i64,
    pub limit: i64,
    pub items: Vec<NotificationItem>,
}

#[derive(Debug, Deserialize)]
pub struct NotificationMarkReadRequest {
    pub ids: Vec<i32>,
}

#[derive(Debug, Serialize)]
pub struct NotificationMarkReadResponse {
    pub updated: u64,
}

#[derive(Debug, Serialize)]
pub struct CommitFieldChange {
    pub note_id: i64,
    pub position: i32,
    pub previous_content: Option<String>,
    pub suggested_content: String,
    pub reviewed: bool,
}

#[derive(Debug, Serialize)]
pub struct CommitTagChange {
    pub note_id: i64,
    pub content: String,
    pub action: bool,
    pub reviewed: bool,
}

#[derive(Debug, Serialize)]
pub struct CommitMoveChange {
    pub note_id: i64,
    pub from_deck: Option<String>,
    pub to_deck: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct CommitSnapshotEvent {
    pub note_id: i64,
    pub note_guid: Option<String>,
    pub version: i64,
    pub event_type: String,
    pub field_name: Option<String>,
    pub created_at: String,
    pub old_text: Option<String>,
    pub new_text: Option<String>,
    pub diff_html: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct CommitDeniedNoteField {
    pub position: i32,
    pub name: String,
    pub content: String,
}

#[derive(Debug, Serialize)]
pub struct CommitDeniedNote {
    pub note_id: i64,
    pub notetype: i64,
    pub guid: Option<String>,
    pub fields: Vec<CommitDeniedNoteField>,
    pub tags: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct CommitSnapshotResponse {
    pub commit_id: i32,
    pub rationale: i32,
    pub info: String,
    pub timestamp: String,
    pub deck_name: String,
    pub author: String,
    pub field_changes: Vec<CommitFieldChange>,
    pub tag_changes: Vec<CommitTagChange>,
    pub deleted_note_ids: Vec<i64>,
    pub move_changes: Vec<CommitMoveChange>,
    pub denied_notes: Vec<CommitDeniedNote>,
    pub events: Vec<CommitSnapshotEvent>,
    pub decision_status: Option<String>,
    pub decision_reason: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct ImpactCounts {
    pub submitted: i64,
    pub accepted: i64,
    pub declined: i64,
    pub pending: i64,
    /// Reviewed with no recorded verdict: per-field/per-tag reviews write no notifications row.
    pub unrecorded: i64,
    pub reviewed: i64,
    /// `None` below `MIN_REVIEWED_FOR_RATE` reviewed suggestions.
    pub acceptance_rate: Option<f64>,
    pub reach: i64,
}

#[derive(Debug, Serialize)]
pub struct ImpactTotals {
    pub submitted: i64,
    pub accepted: i64,
    pub declined: i64,
    pub pending: i64,
    pub unrecorded: i64,
    pub reviewed: i64,
    pub acceptance_rate: Option<f64>,
    pub reach: i64,
    pub decks_contributed_to: i64,
}

#[derive(Debug, Serialize)]
pub struct ImpactMilestone {
    pub accepted: i64,
    pub current: Option<crate::contribution_stats::MilestoneTier>,
    pub next: Option<crate::contribution_stats::MilestoneTier>,
    pub progress_to_next: Option<f64>,
    pub remaining_to_next: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct ImpactLatestAccepted {
    pub deck_name: String,
    pub commit_id: i32,
    pub accepted_at: String,
    /// The maintainer who decided; `None` for decisions made before `actor_user_id` existed.
    pub accepted_by: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct ImpactDeckCommunity {
    pub subscribers: i64,
    pub net_subscribers_30d: Option<i64>,
    pub accepted_30d: i64,
    pub tracking_since: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct ImpactDeck {
    pub deck_hash: String,
    pub deck_name: String,
    pub subscribed_at: Option<String>,
    pub subscribed_days: Option<i64>,
    pub community: ImpactDeckCommunity,
    pub mine: ImpactCounts,
}

#[derive(Debug, Serialize)]
pub struct MyImpactStats {
    pub generated_at: String,
    pub tracking_since: Option<String>,
    pub totals: ImpactTotals,
    pub milestone: ImpactMilestone,
    pub latest_accepted: Option<ImpactLatestAccepted>,
    pub decks: Vec<ImpactDeck>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(body: &str) -> StatsInfo {
        serde_json::from_str(body).expect("body should parse")
    }

    #[test]
    fn consent_version_is_read_when_present() {
        let info = parse(r#"{"deck_hash":"a-b-c","review_history":{},"consent_version":2}"#);
        assert_eq!(info.consent_version, Some(2));
    }

    #[test]
    fn consent_version_is_optional_for_older_clients() {
        let info = parse(r#"{"deck_hash":"a-b-c","review_history":{}}"#);
        assert_eq!(info.consent_version, None);
    }

    #[test]
    fn unusable_consent_versions_are_treated_as_absent() {
        for body in [
            r#"{"deck_hash":"a-b-c","review_history":{},"consent_version":"two"}"#,
            r#"{"deck_hash":"a-b-c","review_history":{},"consent_version":null}"#,
            r#"{"deck_hash":"a-b-c","review_history":{},"consent_version":0}"#,
            r#"{"deck_hash":"a-b-c","review_history":{},"consent_version":-1}"#,
            r#"{"deck_hash":"a-b-c","review_history":{},"consent_version":2.5}"#,
            r#"{"deck_hash":"a-b-c","review_history":{},"consent_version":99999999999}"#,
        ] {
            assert_eq!(parse(body).consent_version, None, "body: {body}");
        }
    }

    #[test]
    fn unknown_fields_do_not_break_the_upload() {
        let info = parse(
            r#"{"deck_hash":"a-b-c","review_history":{},"consent_version":2,"future_field":{"x":1}}"#,
        );
        assert_eq!(info.consent_version, Some(2));
    }

    #[test]
    fn delete_body_cannot_name_a_user() {
        let request: DeleteDeckStatsRequest = serde_json::from_str(
            r#"{"deck_hash":"a-b-c","user_id":7,"userId":7,"username":"mallory"}"#,
        )
        .expect("unknown fields are ignored");
        assert_eq!(request.deck_hash, "a-b-c");
    }

    #[test]
    fn camel_case_spellings_are_accepted() {
        let info = parse(r#"{"deckHash":"a-b-c","review_history":{},"consentVersion":2}"#);
        assert_eq!(info.deck_hash, "a-b-c");
        assert_eq!(info.consent_version, Some(2));

        let request: DeleteDeckStatsRequest =
            serde_json::from_str(r#"{"deckHash":"a-b-c"}"#).expect("alias should parse");
        assert_eq!(request.deck_hash, "a-b-c");
    }

    #[test]
    fn a_body_with_neither_spelling_is_still_rejected() {
        assert!(serde_json::from_str::<DeleteDeckStatsRequest>(r#"{"hash":"a-b-c"}"#).is_err());
    }

    #[test]
    fn get_deck_note_guids_request_parses_deck_hashes() {
        let req: GetDeckNoteGuidsRequest =
            serde_json::from_str(r#"{"deck_hashes":["ack-alabama-alanine","alpha-angel-apart"]}"#)
                .expect("request should parse");
        assert_eq!(
            req.deck_hashes,
            vec!["ack-alabama-alanine", "alpha-angel-apart"]
        );
    }

    #[test]
    fn media_file_info_backwards_compatible() {
        // Old client sending only note_guid
        let json_old = r#"{"hash":"abc","filename":"test.png","note_guid":"g1","file_size":123}"#;
        let info_old: MediaFileInfo = serde_json::from_str(json_old).unwrap();
        assert_eq!(info_old.hash, "abc");
        assert_eq!(info_old.note_guid, "g1");
        assert_eq!(info_old.notetype_guid, None);

        // New client sending notetype_guid and omitting note_guid
        let json_nt =
            r#"{"hash":"def","filename":"_test.css","notetype_guid":"nt1","file_size":456}"#;
        let info_nt: MediaFileInfo = serde_json::from_str(json_nt).unwrap();
        assert_eq!(info_nt.note_guid, "");
        assert_eq!(info_nt.notetype_guid.as_deref(), Some("nt1"));
    }

    #[test]
    fn media_missing_file_backwards_compatible() {
        // Without notetype_id
        let json_old = r#"{"hash":"abc","note_id":12,"filename":"img.png","file_size":100}"#;
        let missing_old: MediaMissingFile = serde_json::from_str(json_old).unwrap();
        assert_eq!(missing_old.note_id, 12);
        assert_eq!(missing_old.notetype_id, None);

        // With notetype_id
        let json_nt =
            r#"{"hash":"def","note_id":0,"notetype_id":34,"filename":"_f.woff","file_size":200}"#;
        let missing_nt: MediaMissingFile = serde_json::from_str(json_nt).unwrap();
        assert_eq!(missing_nt.note_id, 0);
        assert_eq!(missing_nt.notetype_id, Some(34));
    }

    #[test]
    fn note_model_guid_is_optional_and_round_trips() {
        let legacy_json =
            r#"{"id":1,"fields":[{"id":10,"name":"Extra","protected":true}],"name":"Basic"}"#;
        let legacy: NoteModel = serde_json::from_str(legacy_json).unwrap();
        assert_eq!(legacy.id, 1);
        assert_eq!(legacy.guid, "");
        assert_eq!(legacy.name, "Basic");
        assert_eq!(legacy.fields.len(), 1);

        let with_guid = NoteModel {
            id: 2,
            guid: "nt-guid-123".to_string(),
            fields: vec![NoteModelFieldInfo {
                id: 20,
                name: "Notes".to_string(),
                protected: true,
            }],
            name: "Cloze".to_string(),
        };
        let encoded = serde_json::to_string(&with_guid).unwrap();
        let decoded: NoteModel = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded.id, 2);
        assert_eq!(decoded.guid, "nt-guid-123");
        assert_eq!(decoded.name, "Cloze");
        assert_eq!(decoded.fields.len(), 1);
    }
}
