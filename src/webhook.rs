use std::sync::Arc;

use serde_json::json;

use crate::database::AppState;

pub const SUBSCRIBER_MILESTONES: [i32; 12] = [
    25, 50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000, 25_000, 50_000, 100_000,
];

#[must_use]
pub const fn rationale_label(input: i32) -> &'static str {
    match input {
        0 => "None",
        1 => "Deck Creation",
        2 => "Updated content",
        3 => "New content",
        4 => "Content error",
        5 => "Spelling/Grammar",
        6 => "New card",
        7 => "Updated Tags",
        8 => "New Tags",
        9 => "Bulk Suggestion",
        10 => "Other",
        11 => "Card Deletion",
        12 => "Changed Deck",
        _ => "Unknown Rationale",
    }
}

#[must_use]
pub fn highest_milestone_crossed(subscriber_count: i32) -> Option<i32> {
    SUBSCRIBER_MILESTONES
        .iter()
        .copied()
        .filter(|&m| m <= subscriber_count)
        .max()
}

fn is_undefined_table(err: &tokio_postgres::Error) -> bool {
    err.code()
        .is_some_and(|code| *code == tokio_postgres::error::SqlState::UNDEFINED_TABLE)
}

async fn resolve_root_deck(
    client: &tokio_postgres::Client,
    any_deck_id: i64,
) -> Result<Option<(i64, String, String)>, tokio_postgres::Error> {
    let row = client
        .query_opt(
            "WITH RECURSIVE up AS (
                 SELECT id, parent, name, human_hash FROM anki.decks WHERE id = $1 AND deleted_at IS NULL
                 UNION ALL
                 SELECT d.id, d.parent, d.name, d.human_hash
                 FROM anki.decks d
                 JOIN up ON d.id = up.parent
                 WHERE d.deleted_at IS NULL
             )
             SELECT id, COALESCE(name, 'Unnamed Deck'), COALESCE(human_hash, '')
             FROM up
             WHERE parent IS NULL
             LIMIT 1",
            &[&any_deck_id],
        )
        .await?;
    Ok(row.map(|r| (r.get(0), r.get(1), r.get(2))))
}

async fn resolve_username(client: &tokio_postgres::Client, user_id: Option<i32>) -> String {
    let Some(uid) = user_id else {
        return "Anonymous".to_string();
    };
    client
        .query_opt("SELECT username FROM public.users WHERE id = $1", &[&uid])
        .await
        .ok()
        .flatten()
        .map_or_else(|| "Anonymous".to_string(), |r| r.get(0))
}

#[allow(clippy::too_many_arguments)]
pub async fn enqueue_suggestion_submitted(
    state: &Arc<AppState>,
    deck_id: i64,
    commit_id: i32,
    rationale: i32,
    commit_info: &str,
    deck_path: &str,
    author_user_id: Option<i32>,
    is_deletion: bool,
    force_overwrite: bool,
) {
    let Ok(client) = state.db_pool.get().await else {
        return;
    };

    let Ok(Some((root_id, deck_name, deck_hash))) = resolve_root_deck(&client, deck_id).await
    else {
        return;
    };

    let has_hooks_sql = if force_overwrite {
        "SELECT EXISTS (
             SELECT 1 FROM anki.deck_webhooks
             WHERE deck_id = $1 AND enabled = true AND on_direct_push = true
         )"
    } else {
        "SELECT EXISTS (
             SELECT 1 FROM anki.deck_webhooks
             WHERE deck_id = $1 AND enabled = true AND on_suggestion_submitted = true
         )"
    };

    match client.query_one(has_hooks_sql, &[&root_id]).await {
        Ok(row) if !row.get::<_, bool>(0) => return,
        Ok(_) => {}
        Err(err) if is_undefined_table(&err) => return,
        Err(err) => {
            tracing::warn!(error = %err, commit_id, "Failed to check submission webhooks");
            return;
        }
    }

    let (event_type, check_sql, insert_sql) = if force_overwrite {
        (
            "direct_push",
            "SELECT COUNT(DISTINCT note_id)::bigint FROM anki.note_events WHERE commit_id = $1",
            "INSERT INTO anki.webhook_deliveries (webhook_id, event_type, payload)
             SELECT id, $2, $3
             FROM anki.deck_webhooks
             WHERE deck_id = $1 AND enabled = true AND on_direct_push = true",
        )
    } else if is_deletion {
        (
            "suggestion_submitted",
            "SELECT COUNT(DISTINCT note)::bigint FROM anki.card_deletion_suggestions WHERE commit = $1",
            "INSERT INTO anki.webhook_deliveries (webhook_id, event_type, payload)
             SELECT id, $2, $3
             FROM anki.deck_webhooks
             WHERE deck_id = $1 AND enabled = true AND on_suggestion_submitted = true",
        )
    } else {
        (
            "suggestion_submitted",
            "SELECT COUNT(DISTINCT note)::bigint FROM (
                 SELECT note FROM anki.fields WHERE commit = $1 AND reviewed = false
                 UNION ALL
                 SELECT note FROM anki.tags WHERE commit = $1 AND reviewed = false
                 UNION ALL
                 SELECT note FROM anki.card_deletion_suggestions WHERE commit = $1
                 UNION ALL
                 SELECT note FROM anki.note_move_suggestions WHERE commit = $1
             ) AS pending_notes",
            "INSERT INTO anki.webhook_deliveries (webhook_id, event_type, payload)
             SELECT id, $2, $3
             FROM anki.deck_webhooks
             WHERE deck_id = $1 AND enabled = true AND on_suggestion_submitted = true",
        )
    };

    let note_count: i64 = match client.query_one(check_sql, &[&commit_id]).await {
        Ok(row) => row.get(0),
        Err(err) => {
            tracing::warn!(error = %err, commit_id, "Failed to count affected notes for webhook");
            return;
        }
    };
    if note_count <= 0 {
        return;
    }

    let contributor = resolve_username(&client, author_user_id).await;
    let payload = json!({
        "commit_id": commit_id,
        "deck_name": deck_name,
        "deck_hash": deck_hash,
        "deck_path": deck_path,
        "rationale": rationale_label(rationale),
        "commit_info": commit_info,
        "contributor": contributor,
        "note_count": note_count,
        "is_deletion": is_deletion,
    });

    if let Err(err) = client
        .execute(insert_sql, &[&root_id, &event_type, &payload])
        .await
    {
        if !is_undefined_table(&err) {
            tracing::warn!(error = %err, commit_id, "Failed to enqueue submission webhook");
        }
    }
}

pub async fn enqueue_changelog_published(
    state: &Arc<AppState>,
    deck_hash: &str,
    author_user_id: i32,
    message: &str,
) {
    if message.trim().is_empty() {
        return;
    }
    let Ok(client) = state.db_pool.get().await else {
        return;
    };

    let Ok(Some(row)) = client
        .query_opt(
            "SELECT id FROM anki.decks WHERE human_hash = $1 AND deleted_at IS NULL",
            &[&deck_hash],
        )
        .await
    else {
        return;
    };
    let deck_id: i64 = row.get(0);
    let Ok(Some((root_id, deck_name, root_hash))) = resolve_root_deck(&client, deck_id).await
    else {
        return;
    };

    let author = resolve_username(&client, Some(author_user_id)).await;
    let payload = json!({
        "deck_name": deck_name,
        "deck_hash": root_hash,
        "author": author,
        "message": message,
    });

    if let Err(err) = client
        .execute(
            "INSERT INTO anki.webhook_deliveries (webhook_id, event_type, payload)
             SELECT id, 'changelog_published', $2
             FROM anki.deck_webhooks
             WHERE deck_id = $1 AND enabled = true AND on_changelog_published = true",
            &[&root_id, &payload],
        )
        .await
    {
        if !is_undefined_table(&err) {
            tracing::warn!(error = %err, deck_hash, "Failed to enqueue changelog webhook");
        }
    }
}

pub async fn check_and_enqueue_subscriber_milestone(state: &Arc<AppState>, deck_hash: &str) {
    let Ok(client) = state.db_pool.get().await else {
        return;
    };

    let Ok(Some(row)) = client
        .query_opt(
            "SELECT id FROM anki.decks WHERE human_hash = $1 AND deleted_at IS NULL",
            &[&deck_hash],
        )
        .await
    else {
        return;
    };
    let deck_id: i64 = row.get(0);
    let Ok(Some((root_id, deck_name, root_hash))) = resolve_root_deck(&client, deck_id).await
    else {
        return;
    };

    let has_milestone_hooks: bool = match client
        .query_one(
            "SELECT EXISTS (
                 SELECT 1 FROM anki.deck_webhooks
                 WHERE deck_id = $1 AND enabled = true AND on_subscriber_milestone = true
             )",
            &[&root_id],
        )
        .await
    {
        Ok(r) => r.get(0),
        Err(err) if is_undefined_table(&err) => return,
        Err(err) => {
            tracing::warn!(error = %err, deck_hash, "Failed to check milestone webhooks");
            return;
        }
    };
    if !has_milestone_hooks {
        return;
    }

    let total_subs: i32 = match client
        .query_one(
            "WITH RECURSIVE subtree AS (
                 SELECT id FROM anki.decks WHERE id = $1
                 UNION ALL
                 SELECT d.id FROM anki.decks d JOIN subtree s ON d.parent = s.id
                 WHERE d.deleted_at IS NULL
             )
             SELECT COUNT(*)::int
             FROM anki.subscriptions s
             WHERE s.deck_id IN (SELECT id FROM subtree)",
            &[&root_id],
        )
        .await
    {
        Ok(r) => r.get(0),
        Err(err) => {
            tracing::warn!(error = %err, deck_hash, "Failed to count subscribers for milestone");
            return;
        }
    };

    let Some(milestone) = highest_milestone_crossed(total_subs) else {
        return;
    };

    let payload = json!({
        "deck_name": deck_name,
        "deck_hash": root_hash,
        "milestone": milestone,
        "current_subscribers": total_subs,
    });

    if let Err(err) = client
        .execute(
            "WITH claimed AS (
                 UPDATE anki.deck_webhooks
                 SET last_milestone_notified = $2, updated_at = now()
                 WHERE deck_id = $1
                   AND enabled = true
                   AND on_subscriber_milestone = true
                   AND last_milestone_notified < $2
                 RETURNING id
             )
             INSERT INTO anki.webhook_deliveries (webhook_id, event_type, payload)
             SELECT id, 'subscriber_milestone', $3
             FROM claimed",
            &[&root_id, &milestone, &payload],
        )
        .await
    {
        tracing::warn!(error = %err, deck_hash, "Failed to enqueue subscriber milestone webhook");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn highest_milestone_crossed_boundaries() {
        assert_eq!(highest_milestone_crossed(0), None);
        assert_eq!(highest_milestone_crossed(24), None);
        assert_eq!(highest_milestone_crossed(25), Some(25));
        assert_eq!(highest_milestone_crossed(49), Some(25));
        assert_eq!(highest_milestone_crossed(50), Some(50));
        assert_eq!(highest_milestone_crossed(105), Some(100));
        assert_eq!(highest_milestone_crossed(200_000), Some(100_000));
    }

    #[test]
    fn rationale_labels_match_expected_values() {
        assert_eq!(rationale_label(4), "Content error");
        assert_eq!(rationale_label(11), "Card Deletion");
        assert_eq!(rationale_label(999), "Unknown Rationale");
    }
}
