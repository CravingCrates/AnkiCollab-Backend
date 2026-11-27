--
-- PostgreSQL database dump
--

\restrict PQAYRWrYJRCRRHxwpWNOigRRUlrhoZRtbSKi6WXi0XKFjewH9OlwhnAzU23aRJO

-- Dumped from database version 18.7 (Ubuntu 18.7-1.pgdg24.04+5)
-- Dumped by pg_dump version 18.7 (Ubuntu 18.7-1.pgdg24.04+5)

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET transaction_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

--
-- Name: anki; Type: SCHEMA; Schema: -; Owner: postgres
--

CREATE SCHEMA anki;


ALTER SCHEMA anki OWNER TO postgres;

--
-- Name: public; Type: SCHEMA; Schema: -; Owner: postgres
--

-- *not* creating schema, since initdb creates it


ALTER SCHEMA public OWNER TO postgres;

--
-- Name: pg_stat_statements; Type: EXTENSION; Schema: -; Owner: -
--

CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA anki;


--
-- Name: EXTENSION pg_stat_statements; Type: COMMENT; Schema: -; Owner: 
--

COMMENT ON EXTENSION pg_stat_statements IS 'track planning and execution statistics of all SQL statements executed';


--
-- Name: delete_deck(text); Type: FUNCTION; Schema: anki; Owner: postgres
--

CREATE FUNCTION anki.delete_deck(input_hash text) RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
    WITH RECURSIVE subdecks AS (
        SELECT id, human_hash
        FROM decks
        WHERE human_hash = input_hash
        UNION ALL
        SELECT d.id, d.human_hash
        FROM decks d
        JOIN subdecks s ON s.id = d.parent
    )
    DELETE from decks cascade where id in (select id from subdecks);
END;
$$;


ALTER FUNCTION anki.delete_deck(input_hash text) OWNER TO postgres;

--
-- Name: delete_deck_tree(bigint); Type: FUNCTION; Schema: anki; Owner: postgres
--

CREATE FUNCTION anki.delete_deck_tree(p_id bigint) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE
   r record;
BEGIN
   DELETE FROM decks WHERE parent = p_id;

   FOR r IN SELECT id FROM decks WHERE parent = p_id LOOP
      PERFORM delete_deck_tree(r.id);
   END LOOP;

   DELETE FROM decks WHERE id = p_id;
END;
$$;


ALTER FUNCTION anki.delete_deck_tree(p_id bigint) OWNER TO postgres;

--
-- Name: delete_deck_tree_by_hash(text); Type: FUNCTION; Schema: anki; Owner: postgres
--

CREATE FUNCTION anki.delete_deck_tree_by_hash(p_hash text) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE
    r record;
BEGIN
    DELETE FROM decks WHERE human_hash = p_hash;

    FOR r IN (SELECT id FROM decks WHERE parent = (SELECT id FROM decks WHERE human_hash = p_hash)) LOOP
        PERFORM delete_deck_tree(r.id);
    END LOOP;
END;
$$;


ALTER FUNCTION anki.delete_deck_tree_by_hash(p_hash text) OWNER TO postgres;

--
-- Name: normalize_username(); Type: FUNCTION; Schema: anki; Owner: postgres
--

CREATE FUNCTION anki.normalize_username() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    NEW.username = TRIM(LOWER(NEW.username));
    RETURN NEW;
END;
$$;


ALTER FUNCTION anki.normalize_username() OWNER TO postgres;

--
-- Name: truncate_tables(); Type: FUNCTION; Schema: public; Owner: postgres
--

CREATE FUNCTION public.truncate_tables() RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE
    statements CURSOR FOR
        SELECT tablename FROM pg_tables
        WHERE tableowner = 'postgres' AND schemaname = 'anki' AND tablename != 'users';
BEGIN
    FOR stmt IN statements LOOP
        EXECUTE 'TRUNCATE TABLE ' || quote_ident(stmt.tablename) || ' CASCADE;';
    END LOOP;
END;
$$;


ALTER FUNCTION public.truncate_tables() OWNER TO postgres;

--
-- Name: truncate_tables(character varying); Type: FUNCTION; Schema: public; Owner: postgres
--

CREATE FUNCTION public.truncate_tables(username character varying) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE
    statements CURSOR FOR
        SELECT tablename FROM pg_tables
        WHERE tableowner = username AND schemaname = 'public';
BEGIN
    FOR stmt IN statements LOOP
        EXECUTE 'TRUNCATE TABLE ' || quote_ident(stmt.tablename) || ' CASCADE;';
    END LOOP;
END;
$$;


ALTER FUNCTION public.truncate_tables(username character varying) OWNER TO postgres;

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: auth_tokens; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.auth_tokens (
    id integer NOT NULL,
    user_id integer NOT NULL,
    token_hash bytea NOT NULL,
    refresh_token_hash bytea,
    expires_at timestamp with time zone NOT NULL,
    refresh_expires_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    last_used_at timestamp with time zone DEFAULT now() NOT NULL,
    device_id text DEFAULT 'legacy'::text NOT NULL
);


ALTER TABLE anki.auth_tokens OWNER TO postgres;

--
-- Name: auth_tokens_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

ALTER TABLE anki.auth_tokens ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME anki.auth_tokens_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: calculated_stats; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.calculated_stats (
    note_id bigint NOT NULL,
    sample_size integer,
    retention real,
    lapses real,
    reps real,
    retention_stddev real
);


ALTER TABLE anki.calculated_stats OWNER TO postgres;

--
-- Name: card_deletion_suggestions; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.card_deletion_suggestions (
    id integer NOT NULL,
    note bigint,
    creator_ip character varying(255) NOT NULL,
    commit integer
)
WITH (autovacuum_vacuum_scale_factor='0.01', autovacuum_analyze_scale_factor='0.005');


ALTER TABLE anki.card_deletion_suggestions OWNER TO postgres;

--
-- Name: card_deletion_suggestions_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

CREATE SEQUENCE anki.card_deletion_suggestions_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE anki.card_deletion_suggestions_id_seq OWNER TO postgres;

--
-- Name: card_deletion_suggestions_id_seq; Type: SEQUENCE OWNED BY; Schema: anki; Owner: postgres
--

ALTER SEQUENCE anki.card_deletion_suggestions_id_seq OWNED BY anki.card_deletion_suggestions.id;


--
-- Name: changelogs; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.changelogs (
    id bigint NOT NULL,
    deck bigint,
    message text,
    "timestamp" timestamp with time zone
);


ALTER TABLE anki.changelogs OWNER TO postgres;

--
-- Name: changelogs_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

CREATE SEQUENCE anki.changelogs_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE anki.changelogs_id_seq OWNER TO postgres;

--
-- Name: changelogs_id_seq; Type: SEQUENCE OWNED BY; Schema: anki; Owner: postgres
--

ALTER SEQUENCE anki.changelogs_id_seq OWNED BY anki.changelogs.id;


--
-- Name: commits; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.commits (
    commit_id integer NOT NULL,
    rationale integer,
    ip character varying(255),
    "timestamp" timestamp with time zone,
    deck bigint,
    info character varying(255) DEFAULT ''::character varying,
    user_id integer
);
ALTER TABLE ONLY anki.commits ALTER COLUMN deck SET STATISTICS 500;


ALTER TABLE anki.commits OWNER TO postgres;

--
-- Name: commits_commit_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

CREATE SEQUENCE anki.commits_commit_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE anki.commits_commit_id_seq OWNER TO postgres;

--
-- Name: commits_commit_id_seq; Type: SEQUENCE OWNED BY; Schema: anki; Owner: postgres
--

ALTER SEQUENCE anki.commits_commit_id_seq OWNED BY anki.commits.commit_id;


--
-- Name: deck_retention_daily; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.deck_retention_daily (
    deck_id bigint NOT NULL,
    captured_on date NOT NULL,
    avg_retention real NOT NULL,
    avg_lapses real NOT NULL,
    tracked_notes integer NOT NULL
);


ALTER TABLE anki.deck_retention_daily OWNER TO postgres;

--
-- Name: decks; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.decks (
    id bigint NOT NULL,
    name text DEFAULT NULL::character varying,
    description text DEFAULT NULL::character varying,
    owner integer,
    last_update timestamp with time zone,
    parent bigint,
    crowdanki_uuid text,
    human_hash character varying(255) DEFAULT NULL::character varying,
    creator_ip character varying(255),
    full_path text,
    private boolean DEFAULT true,
    stats_enabled boolean DEFAULT false,
    retention real,
    notes_with_stats_count integer DEFAULT 0,
    restrict_notetypes boolean DEFAULT true,
    restrict_subdecks boolean DEFAULT false,
    deleted_at timestamp with time zone,
    stats_learner_count integer
);
ALTER TABLE ONLY anki.decks ALTER COLUMN owner SET STATISTICS 500;


ALTER TABLE anki.decks OWNER TO postgres;

--
-- Name: notes; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.notes (
    id bigint NOT NULL,
    guid character varying(255) NOT NULL,
    notetype bigint NOT NULL,
    deck bigint NOT NULL,
    last_update timestamp with time zone,
    reviewed boolean DEFAULT false NOT NULL,
    creator_ip character varying(255),
    deleted boolean DEFAULT false,
    anki_id bigint DEFAULT 0,
    version bigint DEFAULT 0 NOT NULL
)
WITH (autovacuum_vacuum_scale_factor='0.01', autovacuum_analyze_scale_factor='0.005');


ALTER TABLE anki.notes OWNER TO postgres;

--
-- Name: deck_stats; Type: MATERIALIZED VIEW; Schema: anki; Owner: postgres
--

CREATE MATERIALIZED VIEW anki.deck_stats AS
 WITH RECURSIVE deck_tree AS (
         SELECT decks.id,
            decks.parent,
            decks.id AS root_id
           FROM anki.decks
          WHERE (decks.parent IS NULL)
        UNION ALL
         SELECT d_1.id,
            d_1.parent,
            dt_1.root_id
           FROM (anki.decks d_1
             JOIN deck_tree dt_1 ON ((d_1.parent = dt_1.id)))
        )
 SELECT d.id,
    d.name,
    d.description,
    d.human_hash,
    d.owner,
    d.last_update,
    d.private,
    d.stats_enabled,
    d.deleted_at,
        CASE
            WHEN (count(n.*) = 0) THEN '0'::text
            WHEN (count(n.*) < 100) THEN '<100'::text
            WHEN (count(n.*) < 1000) THEN '<1k'::text
            ELSE ((count(n.*) / 1000) || 'k'::text)
        END AS note_count
   FROM ((anki.decks d
     LEFT JOIN deck_tree dt ON ((dt.root_id = d.id)))
     LEFT JOIN anki.notes n ON (((n.deck = dt.id) AND (n.deleted = false))))
  WHERE ((d.parent IS NULL) AND (d.deleted_at IS NULL))
  GROUP BY d.id, d.name, d.description, d.human_hash, d.owner, d.last_update, d.private, d.stats_enabled, d.deleted_at
  WITH NO DATA;


ALTER MATERIALIZED VIEW anki.deck_stats OWNER TO postgres;

--
-- Name: deck_stats_daily; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.deck_stats_daily (
    deck_id bigint NOT NULL,
    captured_on date NOT NULL,
    subscriber_count integer DEFAULT 0 NOT NULL,
    active_30d integer DEFAULT 0 NOT NULL,
    active_90d integer DEFAULT 0 NOT NULL
);


ALTER TABLE anki.deck_stats_daily OWNER TO postgres;

--
-- Name: deck_subscriptions; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.deck_subscriptions (
    subscription_id bigint NOT NULL,
    subscriber_deck_id bigint NOT NULL,
    base_deck_id bigint NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


ALTER TABLE anki.deck_subscriptions OWNER TO postgres;

--
-- Name: deck_subscriptions_subscription_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

CREATE SEQUENCE anki.deck_subscriptions_subscription_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE anki.deck_subscriptions_subscription_id_seq OWNER TO postgres;

--
-- Name: deck_subscriptions_subscription_id_seq; Type: SEQUENCE OWNED BY; Schema: anki; Owner: postgres
--

ALTER SEQUENCE anki.deck_subscriptions_subscription_id_seq OWNED BY anki.deck_subscriptions.subscription_id;


--
-- Name: deck_webhooks; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.deck_webhooks (
    id bigint NOT NULL,
    deck_id bigint NOT NULL,
    label text DEFAULT ''::text NOT NULL,
    webhook_url_ciphertext bytea NOT NULL,
    webhook_url_nonce bytea NOT NULL,
    url_preview text NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    on_suggestion_submitted boolean DEFAULT true NOT NULL,
    on_suggestion_approved boolean DEFAULT false NOT NULL,
    on_suggestion_denied boolean DEFAULT false NOT NULL,
    on_direct_push boolean DEFAULT false NOT NULL,
    on_changelog_published boolean DEFAULT false NOT NULL,
    on_maintainer_changed boolean DEFAULT false NOT NULL,
    on_subscriber_milestone boolean DEFAULT false NOT NULL,
    digest_frequency text DEFAULT 'none'::text NOT NULL,
    digest_hour_utc smallint DEFAULT 9 NOT NULL,
    digest_day_of_week smallint DEFAULT 1 NOT NULL,
    skip_empty_digest boolean DEFAULT true NOT NULL,
    last_digest_sent_at timestamp with time zone,
    last_milestone_notified integer DEFAULT 0 NOT NULL,
    consecutive_failures integer DEFAULT 0 NOT NULL,
    last_error text,
    last_delivered_at timestamp with time zone,
    disabled_reason text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT deck_webhooks_consecutive_failures_check CHECK ((consecutive_failures >= 0)),
    CONSTRAINT deck_webhooks_digest_day_of_week_check CHECK (((digest_day_of_week >= 1) AND (digest_day_of_week <= 7))),
    CONSTRAINT deck_webhooks_digest_frequency_check CHECK ((digest_frequency = ANY (ARRAY['none'::text, 'daily'::text, 'weekly'::text]))),
    CONSTRAINT deck_webhooks_digest_hour_utc_check CHECK (((digest_hour_utc >= 0) AND (digest_hour_utc <= 23))),
    CONSTRAINT deck_webhooks_label_check CHECK ((char_length(label) <= 64)),
    CONSTRAINT deck_webhooks_url_preview_check CHECK ((char_length(url_preview) <= 200)),
    CONSTRAINT deck_webhooks_webhook_url_ciphertext_check CHECK (((octet_length(webhook_url_ciphertext) >= 28) AND (octet_length(webhook_url_ciphertext) <= 1024))),
    CONSTRAINT deck_webhooks_webhook_url_nonce_check CHECK ((octet_length(webhook_url_nonce) = 12))
);


ALTER TABLE anki.deck_webhooks OWNER TO postgres;

--
-- Name: deck_webhooks_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

ALTER TABLE anki.deck_webhooks ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME anki.deck_webhooks_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: decks_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

CREATE SEQUENCE anki.decks_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE anki.decks_id_seq OWNER TO postgres;

--
-- Name: decks_id_seq; Type: SEQUENCE OWNED BY; Schema: anki; Owner: postgres
--

ALTER SEQUENCE anki.decks_id_seq OWNED BY anki.decks.id;


--
-- Name: fields; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.fields (
    id bigint NOT NULL,
    note bigint NOT NULL,
    "position" oid NOT NULL,
    content text,
    reviewed boolean DEFAULT false NOT NULL,
    creator_ip character varying(255),
    commit integer
)
WITH (autovacuum_vacuum_scale_factor='0.01', autovacuum_analyze_scale_factor='0.005');


ALTER TABLE anki.fields OWNER TO postgres;

--
-- Name: fields_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

CREATE SEQUENCE anki.fields_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE anki.fields_id_seq OWNER TO postgres;

--
-- Name: fields_id_seq; Type: SEQUENCE OWNED BY; Schema: anki; Owner: postgres
--

ALTER SEQUENCE anki.fields_id_seq OWNED BY anki.fields.id;


--
-- Name: login_logs; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.login_logs (
    id bigint NOT NULL,
    user_id integer NOT NULL,
    occurred_at timestamp with time zone DEFAULT now() NOT NULL,
    ip_address inet NOT NULL
);


ALTER TABLE anki.login_logs OWNER TO postgres;

--
-- Name: login_logs_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

CREATE SEQUENCE anki.login_logs_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE anki.login_logs_id_seq OWNER TO postgres;

--
-- Name: login_logs_id_seq; Type: SEQUENCE OWNED BY; Schema: anki; Owner: postgres
--

ALTER SEQUENCE anki.login_logs_id_seq OWNED BY anki.login_logs.id;


--
-- Name: maintainers; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.maintainers (
    id integer NOT NULL,
    deck bigint,
    user_id integer
);
ALTER TABLE ONLY anki.maintainers ALTER COLUMN user_id SET STATISTICS 500;


ALTER TABLE anki.maintainers OWNER TO postgres;

--
-- Name: maintainers_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

CREATE SEQUENCE anki.maintainers_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE anki.maintainers_id_seq OWNER TO postgres;

--
-- Name: maintainers_id_seq; Type: SEQUENCE OWNED BY; Schema: anki; Owner: postgres
--

ALTER SEQUENCE anki.maintainers_id_seq OWNED BY anki.maintainers.id;


--
-- Name: media; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.media (
    id integer NOT NULL,
    filename text NOT NULL,
    deck bigint NOT NULL
);


ALTER TABLE anki.media OWNER TO postgres;

--
-- Name: media_bulk_uploads; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.media_bulk_uploads (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    metadata jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


ALTER TABLE anki.media_bulk_uploads OWNER TO postgres;

--
-- Name: media_files; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.media_files (
    id bigint NOT NULL,
    hash character varying(64) NOT NULL,
    file_size bigint DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
)
WITH (autovacuum_vacuum_scale_factor='0.01');


ALTER TABLE anki.media_files OWNER TO postgres;

--
-- Name: media_files_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

ALTER TABLE anki.media_files ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME anki.media_files_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: media_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

CREATE SEQUENCE anki.media_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE anki.media_id_seq OWNER TO postgres;

--
-- Name: media_id_seq; Type: SEQUENCE OWNED BY; Schema: anki; Owner: postgres
--

ALTER SEQUENCE anki.media_id_seq OWNED BY anki.media.id;


--
-- Name: media_operations_log; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.media_operations_log (
    id bigint NOT NULL,
    operation_type integer NOT NULL,
    user_id integer,
    ip_address character varying(45) NOT NULL,
    "timestamp" timestamp with time zone NOT NULL,
    file_hash character varying(64),
    file_name character varying(255),
    file_size bigint
);


ALTER TABLE anki.media_operations_log OWNER TO postgres;

--
-- Name: media_operations_log_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

ALTER TABLE anki.media_operations_log ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME anki.media_operations_log_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: media_references; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.media_references (
    id bigint NOT NULL,
    media_id bigint NOT NULL,
    note_id bigint,
    file_name character varying(255) NOT NULL
)
WITH (autovacuum_vacuum_scale_factor='0.01');


ALTER TABLE anki.media_references OWNER TO postgres;

--
-- Name: media_references_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

ALTER TABLE anki.media_references ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME anki.media_references_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: note_events; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.note_events (
    id bigint NOT NULL,
    note_id bigint,
    version bigint NOT NULL,
    event_type text NOT NULL,
    actor_user_id integer,
    commit_id integer,
    approved boolean,
    old_value jsonb,
    new_value jsonb,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


ALTER TABLE anki.note_events OWNER TO postgres;

--
-- Name: note_events_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

CREATE SEQUENCE anki.note_events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE anki.note_events_id_seq OWNER TO postgres;

--
-- Name: note_events_id_seq; Type: SEQUENCE OWNED BY; Schema: anki; Owner: postgres
--

ALTER SEQUENCE anki.note_events_id_seq OWNED BY anki.note_events.id;


--
-- Name: note_inheritance; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.note_inheritance (
    inheritance_id bigint NOT NULL,
    subscriber_note_id bigint NOT NULL,
    base_note_id bigint NOT NULL,
    subscribed_fields integer[],
    removed_base_tags text[] DEFAULT '{}'::text[],
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


ALTER TABLE anki.note_inheritance OWNER TO postgres;

--
-- Name: note_inheritance_inheritance_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

CREATE SEQUENCE anki.note_inheritance_inheritance_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE anki.note_inheritance_inheritance_id_seq OWNER TO postgres;

--
-- Name: note_inheritance_inheritance_id_seq; Type: SEQUENCE OWNED BY; Schema: anki; Owner: postgres
--

ALTER SEQUENCE anki.note_inheritance_inheritance_id_seq OWNED BY anki.note_inheritance.inheritance_id;


--
-- Name: note_move_suggestions; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.note_move_suggestions (
    id integer NOT NULL,
    original_deck bigint,
    target_deck bigint,
    note bigint,
    creator_ip character varying(255) NOT NULL,
    commit integer
);


ALTER TABLE anki.note_move_suggestions OWNER TO postgres;

--
-- Name: note_move_suggestions_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

CREATE SEQUENCE anki.note_move_suggestions_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE anki.note_move_suggestions_id_seq OWNER TO postgres;

--
-- Name: note_move_suggestions_id_seq; Type: SEQUENCE OWNED BY; Schema: anki; Owner: postgres
--

ALTER SEQUENCE anki.note_move_suggestions_id_seq OWNED BY anki.note_move_suggestions.id;


--
-- Name: note_stats; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.note_stats (
    id integer NOT NULL,
    note_id bigint,
    user_hash character varying(64),
    retention integer,
    lapses integer,
    reps integer,
    consent_version integer
)
WITH (autovacuum_vacuum_scale_factor='0.01', autovacuum_analyze_scale_factor='0.005', fillfactor='60');


ALTER TABLE anki.note_stats OWNER TO postgres;

--
-- Name: note_stats_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

CREATE SEQUENCE anki.note_stats_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE anki.note_stats_id_seq OWNER TO postgres;

--
-- Name: note_stats_id_seq; Type: SEQUENCE OWNED BY; Schema: anki; Owner: postgres
--

ALTER SEQUENCE anki.note_stats_id_seq OWNED BY anki.note_stats.id;


--
-- Name: notes_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

CREATE SEQUENCE anki.notes_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE anki.notes_id_seq OWNER TO postgres;

--
-- Name: notes_id_seq; Type: SEQUENCE OWNED BY; Schema: anki; Owner: postgres
--

ALTER SEQUENCE anki.notes_id_seq OWNED BY anki.notes.id;


--
-- Name: notetype; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.notetype (
    id bigint NOT NULL,
    guid text NOT NULL,
    css text,
    latex_post text,
    latex_pre text,
    latex_svg boolean,
    name text,
    type integer DEFAULT 0,
    owner integer,
    original_stock_kind integer DEFAULT 0 NOT NULL,
    sortf integer DEFAULT 0,
    req text
);


ALTER TABLE anki.notetype OWNER TO postgres;

--
-- Name: notetype_field; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.notetype_field (
    id bigint NOT NULL,
    notetype bigint NOT NULL,
    description text,
    font text,
    name text,
    ord integer,
    rtl boolean,
    size integer,
    sticky boolean,
    "position" oid NOT NULL,
    protected boolean DEFAULT false,
    anki_id bigint DEFAULT 0 NOT NULL,
    tag integer DEFAULT 0 NOT NULL
);


ALTER TABLE anki.notetype_field OWNER TO postgres;

--
-- Name: notetype_field_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

CREATE SEQUENCE anki.notetype_field_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE anki.notetype_field_id_seq OWNER TO postgres;

--
-- Name: notetype_field_id_seq; Type: SEQUENCE OWNED BY; Schema: anki; Owner: postgres
--

ALTER SEQUENCE anki.notetype_field_id_seq OWNED BY anki.notetype_field.id;


--
-- Name: notetype_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

CREATE SEQUENCE anki.notetype_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE anki.notetype_id_seq OWNER TO postgres;

--
-- Name: notetype_id_seq; Type: SEQUENCE OWNED BY; Schema: anki; Owner: postgres
--

ALTER SEQUENCE anki.notetype_id_seq OWNED BY anki.notetype.id;


--
-- Name: notetype_media_references; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.notetype_media_references (
    id bigint NOT NULL,
    media_id bigint NOT NULL,
    notetype_id bigint NOT NULL,
    file_name character varying(255) NOT NULL
)
WITH (autovacuum_vacuum_scale_factor='0.01');


ALTER TABLE anki.notetype_media_references OWNER TO postgres;

--
-- Name: notetype_media_references_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

ALTER TABLE anki.notetype_media_references ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME anki.notetype_media_references_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: notetype_template; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.notetype_template (
    id bigint NOT NULL,
    notetype bigint NOT NULL,
    qfmt text,
    afmt text,
    bqfmt text,
    bafmt text,
    bfont text,
    bsize integer,
    name text,
    "position" oid NOT NULL,
    anki_id bigint DEFAULT 0 NOT NULL,
    ord integer DEFAULT 0
);


ALTER TABLE anki.notetype_template OWNER TO postgres;

--
-- Name: notetype_template_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

CREATE SEQUENCE anki.notetype_template_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE anki.notetype_template_id_seq OWNER TO postgres;

--
-- Name: notetype_template_id_seq; Type: SEQUENCE OWNED BY; Schema: anki; Owner: postgres
--

ALTER SEQUENCE anki.notetype_template_id_seq OWNED BY anki.notetype_template.id;


--
-- Name: notifications; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.notifications (
    id integer NOT NULL,
    user_id integer NOT NULL,
    commit_id integer NOT NULL,
    deck_id bigint NOT NULL,
    status character varying(32) NOT NULL,
    reason text,
    is_read boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    actor_user_id integer,
    CONSTRAINT notifications_status_check CHECK (((status)::text = ANY ((ARRAY['approved'::character varying, 'denied'::character varying])::text[])))
);


ALTER TABLE anki.notifications OWNER TO postgres;

--
-- Name: notifications_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

CREATE SEQUENCE anki.notifications_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE anki.notifications_id_seq OWNER TO postgres;

--
-- Name: notifications_id_seq; Type: SEQUENCE OWNED BY; Schema: anki; Owner: postgres
--

ALTER SEQUENCE anki.notifications_id_seq OWNED BY anki.notifications.id;


--
-- Name: optional_tags; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.optional_tags (
    id integer NOT NULL,
    deck bigint,
    tag_group character varying(255)
);


ALTER TABLE anki.optional_tags OWNER TO postgres;

--
-- Name: optional_tags_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

CREATE SEQUENCE anki.optional_tags_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE anki.optional_tags_id_seq OWNER TO postgres;

--
-- Name: optional_tags_id_seq; Type: SEQUENCE OWNED BY; Schema: anki; Owner: postgres
--

ALTER SEQUENCE anki.optional_tags_id_seq OWNED BY anki.optional_tags.id;


--
-- Name: subscription_field_policy; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.subscription_field_policy (
    subscriber_deck_id bigint NOT NULL,
    base_deck_id bigint NOT NULL,
    notetype_id bigint NOT NULL,
    subscribed_fields integer[]
);


ALTER TABLE anki.subscription_field_policy OWNER TO postgres;

--
-- Name: subscriptions; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.subscriptions (
    id integer NOT NULL,
    user_hash character varying(255) NOT NULL,
    deck_id bigint NOT NULL,
    created_at timestamp with time zone,
    last_synced_at timestamp with time zone
);


ALTER TABLE anki.subscriptions OWNER TO postgres;

--
-- Name: subscriptions_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

CREATE SEQUENCE anki.subscriptions_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE anki.subscriptions_id_seq OWNER TO postgres;

--
-- Name: subscriptions_id_seq; Type: SEQUENCE OWNED BY; Schema: anki; Owner: postgres
--

ALTER SEQUENCE anki.subscriptions_id_seq OWNED BY anki.subscriptions.id;


--
-- Name: tags; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.tags (
    id bigint NOT NULL,
    note bigint NOT NULL,
    content text,
    reviewed boolean DEFAULT false NOT NULL,
    creator_ip character varying(255),
    action boolean DEFAULT true,
    commit integer
)
WITH (autovacuum_vacuum_scale_factor='0.01', autovacuum_analyze_scale_factor='0.005');


ALTER TABLE anki.tags OWNER TO postgres;

--
-- Name: tags_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

CREATE SEQUENCE anki.tags_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE anki.tags_id_seq OWNER TO postgres;

--
-- Name: tags_id_seq; Type: SEQUENCE OWNED BY; Schema: anki; Owner: postgres
--

ALTER SEQUENCE anki.tags_id_seq OWNED BY anki.tags.id;


--
-- Name: user_quotas; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.user_quotas (
    user_id integer NOT NULL,
    storage_used bigint DEFAULT 0 NOT NULL,
    upload_count integer DEFAULT 0 NOT NULL,
    download_count integer DEFAULT 0 NOT NULL,
    last_reset timestamp with time zone NOT NULL
);


ALTER TABLE anki.user_quotas OWNER TO postgres;

--
-- Name: webhook_deliveries; Type: TABLE; Schema: anki; Owner: postgres
--

CREATE TABLE anki.webhook_deliveries (
    id bigint NOT NULL,
    webhook_id bigint NOT NULL,
    event_type text NOT NULL,
    payload jsonb NOT NULL,
    state text DEFAULT 'pending'::text NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    next_attempt_at timestamp with time zone DEFAULT now() NOT NULL,
    claimed_at timestamp with time zone,
    finished_at timestamp with time zone,
    last_error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT webhook_deliveries_attempts_check CHECK ((attempts >= 0)),
    CONSTRAINT webhook_deliveries_event_type_check CHECK (((char_length(event_type) >= 1) AND (char_length(event_type) <= 64))),
    CONSTRAINT webhook_deliveries_state_check CHECK ((state = ANY (ARRAY['pending'::text, 'running'::text, 'done'::text, 'failed'::text])))
);


ALTER TABLE anki.webhook_deliveries OWNER TO postgres;

--
-- Name: webhook_deliveries_id_seq; Type: SEQUENCE; Schema: anki; Owner: postgres
--

ALTER TABLE anki.webhook_deliveries ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME anki.webhook_deliveries_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: device_pair_sessions; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.device_pair_sessions (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    code character varying(7) NOT NULL,
    poll_token_hash bytea NOT NULL,
    device_id text NOT NULL,
    user_id integer,
    status character varying(16) DEFAULT 'pending'::character varying NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT device_pair_sessions_status_check CHECK (((status)::text = ANY ((ARRAY['pending'::character varying, 'approved'::character varying, 'consumed'::character varying, 'rejected'::character varying])::text[])))
);


ALTER TABLE public.device_pair_sessions OWNER TO postgres;

--
-- Name: erasure_jobs; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.erasure_jobs (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    user_id integer NOT NULL,
    deck_hash character varying(255) NOT NULL,
    state text DEFAULT 'pending'::text NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    requested_at timestamp with time zone DEFAULT now() NOT NULL,
    next_attempt_at timestamp with time zone DEFAULT now() NOT NULL,
    claimed_at timestamp with time zone,
    last_error text,
    finished_at timestamp with time zone,
    CONSTRAINT erasure_jobs_state_check CHECK ((state = ANY (ARRAY['pending'::text, 'running'::text, 'done'::text, 'failed'::text])))
);


ALTER TABLE public.erasure_jobs OWNER TO postgres;

--
-- Name: passkey_credentials; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.passkey_credentials (
    id integer NOT NULL,
    user_id integer NOT NULL,
    name character varying(64) DEFAULT 'Passkey'::character varying NOT NULL,
    credential_id bytea NOT NULL,
    passkey jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    last_used_at timestamp with time zone
);


ALTER TABLE public.passkey_credentials OWNER TO postgres;

--
-- Name: passkey_credentials_id_seq; Type: SEQUENCE; Schema: public; Owner: postgres
--

ALTER TABLE public.passkey_credentials ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
    SEQUENCE NAME public.passkey_credentials_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1
);


--
-- Name: users; Type: TABLE; Schema: public; Owner: postgres
--

CREATE TABLE public.users (
    id integer NOT NULL,
    username character varying(254) NOT NULL,
    password character varying(255) NOT NULL,
    is_admin boolean DEFAULT false,
    signup_ip inet NOT NULL,
    created_at timestamp without time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    uuid uuid DEFAULT gen_random_uuid() NOT NULL
);


ALTER TABLE public.users OWNER TO postgres;

--
-- Name: users_id_seq; Type: SEQUENCE; Schema: public; Owner: postgres
--

CREATE SEQUENCE public.users_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


ALTER SEQUENCE public.users_id_seq OWNER TO postgres;

--
-- Name: users_id_seq; Type: SEQUENCE OWNED BY; Schema: public; Owner: postgres
--

ALTER SEQUENCE public.users_id_seq OWNED BY public.users.id;


--
-- Name: card_deletion_suggestions id; Type: DEFAULT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.card_deletion_suggestions ALTER COLUMN id SET DEFAULT nextval('anki.card_deletion_suggestions_id_seq'::regclass);


--
-- Name: changelogs id; Type: DEFAULT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.changelogs ALTER COLUMN id SET DEFAULT nextval('anki.changelogs_id_seq'::regclass);


--
-- Name: commits commit_id; Type: DEFAULT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.commits ALTER COLUMN commit_id SET DEFAULT nextval('anki.commits_commit_id_seq'::regclass);


--
-- Name: deck_subscriptions subscription_id; Type: DEFAULT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.deck_subscriptions ALTER COLUMN subscription_id SET DEFAULT nextval('anki.deck_subscriptions_subscription_id_seq'::regclass);


--
-- Name: decks id; Type: DEFAULT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.decks ALTER COLUMN id SET DEFAULT nextval('anki.decks_id_seq'::regclass);


--
-- Name: fields id; Type: DEFAULT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.fields ALTER COLUMN id SET DEFAULT nextval('anki.fields_id_seq'::regclass);


--
-- Name: login_logs id; Type: DEFAULT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.login_logs ALTER COLUMN id SET DEFAULT nextval('anki.login_logs_id_seq'::regclass);


--
-- Name: maintainers id; Type: DEFAULT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.maintainers ALTER COLUMN id SET DEFAULT nextval('anki.maintainers_id_seq'::regclass);


--
-- Name: media id; Type: DEFAULT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.media ALTER COLUMN id SET DEFAULT nextval('anki.media_id_seq'::regclass);


--
-- Name: note_events id; Type: DEFAULT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.note_events ALTER COLUMN id SET DEFAULT nextval('anki.note_events_id_seq'::regclass);


--
-- Name: note_inheritance inheritance_id; Type: DEFAULT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.note_inheritance ALTER COLUMN inheritance_id SET DEFAULT nextval('anki.note_inheritance_inheritance_id_seq'::regclass);


--
-- Name: note_move_suggestions id; Type: DEFAULT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.note_move_suggestions ALTER COLUMN id SET DEFAULT nextval('anki.note_move_suggestions_id_seq'::regclass);


--
-- Name: note_stats id; Type: DEFAULT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.note_stats ALTER COLUMN id SET DEFAULT nextval('anki.note_stats_id_seq'::regclass);


--
-- Name: notes id; Type: DEFAULT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notes ALTER COLUMN id SET DEFAULT nextval('anki.notes_id_seq'::regclass);


--
-- Name: notetype id; Type: DEFAULT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notetype ALTER COLUMN id SET DEFAULT nextval('anki.notetype_id_seq'::regclass);


--
-- Name: notetype_field id; Type: DEFAULT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notetype_field ALTER COLUMN id SET DEFAULT nextval('anki.notetype_field_id_seq'::regclass);


--
-- Name: notetype_template id; Type: DEFAULT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notetype_template ALTER COLUMN id SET DEFAULT nextval('anki.notetype_template_id_seq'::regclass);


--
-- Name: notifications id; Type: DEFAULT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notifications ALTER COLUMN id SET DEFAULT nextval('anki.notifications_id_seq'::regclass);


--
-- Name: optional_tags id; Type: DEFAULT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.optional_tags ALTER COLUMN id SET DEFAULT nextval('anki.optional_tags_id_seq'::regclass);


--
-- Name: subscriptions id; Type: DEFAULT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.subscriptions ALTER COLUMN id SET DEFAULT nextval('anki.subscriptions_id_seq'::regclass);


--
-- Name: tags id; Type: DEFAULT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.tags ALTER COLUMN id SET DEFAULT nextval('anki.tags_id_seq'::regclass);


--
-- Name: users id; Type: DEFAULT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.users ALTER COLUMN id SET DEFAULT nextval('public.users_id_seq'::regclass);


--
-- Name: auth_tokens auth_tokens_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.auth_tokens
    ADD CONSTRAINT auth_tokens_pkey PRIMARY KEY (id);


--
-- Name: calculated_stats calculated_stats_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.calculated_stats
    ADD CONSTRAINT calculated_stats_pkey PRIMARY KEY (note_id);


--
-- Name: card_deletion_suggestions card_deletion_suggestions_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.card_deletion_suggestions
    ADD CONSTRAINT card_deletion_suggestions_pkey PRIMARY KEY (id);


--
-- Name: changelogs changelogs_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.changelogs
    ADD CONSTRAINT changelogs_pkey PRIMARY KEY (id);


--
-- Name: commits commits_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.commits
    ADD CONSTRAINT commits_pkey PRIMARY KEY (commit_id);


--
-- Name: deck_retention_daily deck_retention_daily_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.deck_retention_daily
    ADD CONSTRAINT deck_retention_daily_pkey PRIMARY KEY (deck_id, captured_on);


--
-- Name: deck_stats_daily deck_stats_daily_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.deck_stats_daily
    ADD CONSTRAINT deck_stats_daily_pkey PRIMARY KEY (deck_id, captured_on);


--
-- Name: deck_subscriptions deck_subscriptions_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.deck_subscriptions
    ADD CONSTRAINT deck_subscriptions_pkey PRIMARY KEY (subscription_id);


--
-- Name: deck_webhooks deck_webhooks_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.deck_webhooks
    ADD CONSTRAINT deck_webhooks_pkey PRIMARY KEY (id);


--
-- Name: decks hash_unique; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.decks
    ADD CONSTRAINT hash_unique UNIQUE (human_hash);


--
-- Name: notes idunique; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notes
    ADD CONSTRAINT idunique UNIQUE (id);


--
-- Name: decks idx_16391_primary; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.decks
    ADD CONSTRAINT idx_16391_primary PRIMARY KEY (id);


--
-- Name: fields idx_16401_primary; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.fields
    ADD CONSTRAINT idx_16401_primary PRIMARY KEY (id);


--
-- Name: notes idx_16409_primary; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notes
    ADD CONSTRAINT idx_16409_primary PRIMARY KEY (id);


--
-- Name: notetype idx_16415_primary; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notetype
    ADD CONSTRAINT idx_16415_primary PRIMARY KEY (id);


--
-- Name: notetype_field idx_16422_primary; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notetype_field
    ADD CONSTRAINT idx_16422_primary PRIMARY KEY (id);


--
-- Name: notetype_template idx_16429_primary; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notetype_template
    ADD CONSTRAINT idx_16429_primary PRIMARY KEY (id);


--
-- Name: tags idx_16436_primary; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.tags
    ADD CONSTRAINT idx_16436_primary PRIMARY KEY (id);


--
-- Name: login_logs login_logs_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.login_logs
    ADD CONSTRAINT login_logs_pkey PRIMARY KEY (id);


--
-- Name: maintainers maintainers_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.maintainers
    ADD CONSTRAINT maintainers_pkey PRIMARY KEY (id);


--
-- Name: media_bulk_uploads media_bulk_uploads_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.media_bulk_uploads
    ADD CONSTRAINT media_bulk_uploads_pkey PRIMARY KEY (id);


--
-- Name: media_files media_files_hash_key; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.media_files
    ADD CONSTRAINT media_files_hash_key UNIQUE (hash);


--
-- Name: media_files media_files_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.media_files
    ADD CONSTRAINT media_files_pkey PRIMARY KEY (id);


--
-- Name: media_operations_log media_operations_log_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.media_operations_log
    ADD CONSTRAINT media_operations_log_pkey PRIMARY KEY (id);


--
-- Name: media media_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.media
    ADD CONSTRAINT media_pkey PRIMARY KEY (id);


--
-- Name: media_references media_references_media_id_note_id_key; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.media_references
    ADD CONSTRAINT media_references_media_id_note_id_key UNIQUE (media_id, note_id);


--
-- Name: media_references media_references_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.media_references
    ADD CONSTRAINT media_references_pkey PRIMARY KEY (id);


--
-- Name: note_events note_events_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.note_events
    ADD CONSTRAINT note_events_pkey PRIMARY KEY (id);


--
-- Name: note_inheritance note_inheritance_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.note_inheritance
    ADD CONSTRAINT note_inheritance_pkey PRIMARY KEY (inheritance_id);


--
-- Name: note_inheritance note_inheritance_subscriber_note_id_key; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.note_inheritance
    ADD CONSTRAINT note_inheritance_subscriber_note_id_key UNIQUE (subscriber_note_id);


--
-- Name: note_move_suggestions note_move_suggestions_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.note_move_suggestions
    ADD CONSTRAINT note_move_suggestions_pkey PRIMARY KEY (id);


--
-- Name: note_stats note_stats_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.note_stats
    ADD CONSTRAINT note_stats_pkey PRIMARY KEY (id);


--
-- Name: note_stats note_stats_user_hash_note_id_key; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.note_stats
    ADD CONSTRAINT note_stats_user_hash_note_id_key UNIQUE (user_hash, note_id);


--
-- Name: card_deletion_suggestions note_unique; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.card_deletion_suggestions
    ADD CONSTRAINT note_unique UNIQUE (note);


--
-- Name: notes notes_deck_guid_unique; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notes
    ADD CONSTRAINT notes_deck_guid_unique UNIQUE (deck, guid);


--
-- Name: notetype_media_references notetype_media_references_notetype_id_file_name_key; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notetype_media_references
    ADD CONSTRAINT notetype_media_references_notetype_id_file_name_key UNIQUE (notetype_id, file_name);


--
-- Name: notetype_media_references notetype_media_references_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notetype_media_references
    ADD CONSTRAINT notetype_media_references_pkey PRIMARY KEY (id);


--
-- Name: notifications notifications_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notifications
    ADD CONSTRAINT notifications_pkey PRIMARY KEY (id);


--
-- Name: optional_tags optional_tags_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.optional_tags
    ADD CONSTRAINT optional_tags_pkey PRIMARY KEY (id);


--
-- Name: subscription_field_policy subscription_field_policy_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.subscription_field_policy
    ADD CONSTRAINT subscription_field_policy_pkey PRIMARY KEY (subscriber_deck_id, base_deck_id, notetype_id);


--
-- Name: subscriptions subscriptions_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.subscriptions
    ADD CONSTRAINT subscriptions_pkey PRIMARY KEY (id);


--
-- Name: subscriptions unique_ip_deck; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.subscriptions
    ADD CONSTRAINT unique_ip_deck UNIQUE (user_hash, deck_id);


--
-- Name: deck_subscriptions uq_deck_subscription; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.deck_subscriptions
    ADD CONSTRAINT uq_deck_subscription UNIQUE (subscriber_deck_id, base_deck_id);


--
-- Name: user_quotas user_quotas_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.user_quotas
    ADD CONSTRAINT user_quotas_pkey PRIMARY KEY (user_id);


--
-- Name: webhook_deliveries webhook_deliveries_pkey; Type: CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.webhook_deliveries
    ADD CONSTRAINT webhook_deliveries_pkey PRIMARY KEY (id);


--
-- Name: device_pair_sessions device_pair_sessions_code_key; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.device_pair_sessions
    ADD CONSTRAINT device_pair_sessions_code_key UNIQUE (code);


--
-- Name: device_pair_sessions device_pair_sessions_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.device_pair_sessions
    ADD CONSTRAINT device_pair_sessions_pkey PRIMARY KEY (id);


--
-- Name: device_pair_sessions device_pair_sessions_poll_token_hash_key; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.device_pair_sessions
    ADD CONSTRAINT device_pair_sessions_poll_token_hash_key UNIQUE (poll_token_hash);


--
-- Name: erasure_jobs erasure_jobs_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.erasure_jobs
    ADD CONSTRAINT erasure_jobs_pkey PRIMARY KEY (id);


--
-- Name: passkey_credentials passkey_credentials_credential_id_key; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.passkey_credentials
    ADD CONSTRAINT passkey_credentials_credential_id_key UNIQUE (credential_id);


--
-- Name: passkey_credentials passkey_credentials_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.passkey_credentials
    ADD CONSTRAINT passkey_credentials_pkey PRIMARY KEY (id);


--
-- Name: users users_email_key; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.users
    ADD CONSTRAINT users_email_key UNIQUE (username);


--
-- Name: users users_pkey; Type: CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.users
    ADD CONSTRAINT users_pkey PRIMARY KEY (id);


--
-- Name: decks_owner_parent_name_uniq; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE UNIQUE INDEX decks_owner_parent_name_uniq ON anki.decks USING btree (owner, parent, name);


--
-- Name: idx_16391_owner; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_16391_owner ON anki.decks USING btree (owner);


--
-- Name: idx_16422_notetype; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_16422_notetype ON anki.notetype_field USING btree (notetype);


--
-- Name: idx_16429_notetype; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_16429_notetype ON anki.notetype_template USING btree (notetype);


--
-- Name: idx_auth_tokens_refresh_token_hash; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_auth_tokens_refresh_token_hash ON anki.auth_tokens USING btree (refresh_token_hash);


--
-- Name: idx_auth_tokens_token_hash; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_auth_tokens_token_hash ON anki.auth_tokens USING btree (token_hash);


--
-- Name: idx_auth_tokens_user_device; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE UNIQUE INDEX idx_auth_tokens_user_device ON anki.auth_tokens USING btree (user_id, device_id);


--
-- Name: idx_commits_deck; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_commits_deck ON anki.commits USING btree (deck) WHERE (deck IS NOT NULL);


--
-- Name: idx_commits_id_deck; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_commits_id_deck ON anki.commits USING btree (commit_id, deck);


--
-- Name: idx_commits_user_deck; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_commits_user_deck ON anki.commits USING btree (user_id) WHERE (deck IS NOT NULL);


--
-- Name: idx_deck_lastupdate; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_deck_lastupdate ON anki.decks USING btree (last_update);


--
-- Name: idx_deck_subscriptions_base; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_deck_subscriptions_base ON anki.deck_subscriptions USING btree (base_deck_id);


--
-- Name: idx_deck_webhooks_deck_id; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_deck_webhooks_deck_id ON anki.deck_webhooks USING btree (deck_id);


--
-- Name: idx_deck_webhooks_digest_due; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_deck_webhooks_digest_due ON anki.deck_webhooks USING btree (digest_frequency, last_digest_sent_at) WHERE ((enabled = true) AND (digest_frequency <> 'none'::text));


--
-- Name: idx_fields_note_position_reviewed; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE UNIQUE INDEX idx_fields_note_position_reviewed ON anki.fields USING btree (note, "position") WHERE (reviewed = true);


--
-- Name: idx_fields_unreviewed; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_fields_unreviewed ON anki.fields USING btree (commit, note) WHERE (reviewed = false);


--
-- Name: idx_guid_owner; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE UNIQUE INDEX idx_guid_owner ON anki.notetype USING btree (guid, owner);


--
-- Name: idx_media_refs_covering; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_media_refs_covering ON anki.media_references USING btree (note_id) INCLUDE (media_id, file_name);


--
-- Name: idx_note_events_note_version_desc; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_note_events_note_version_desc ON anki.note_events USING btree (note_id, version DESC);


--
-- Name: idx_note_inheritance_base_note; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_note_inheritance_base_note ON anki.note_inheritance USING btree (base_note_id);


--
-- Name: idx_note_stats_note_id; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_note_stats_note_id ON anki.note_stats USING btree (note_id);


--
-- Name: idx_notes_deck_notetype; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_notes_deck_notetype ON anki.notes USING btree (deck, notetype);


--
-- Name: idx_notes_notetype; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_notes_notetype ON anki.notes USING btree (notetype);


--
-- Name: idx_notes_sync_query; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_notes_sync_query ON anki.notes USING btree (deck, id) WHERE ((reviewed = true) AND (deleted = false));


--
-- Name: idx_notetype_field_protected_notetype; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_notetype_field_protected_notetype ON anki.notetype_field USING btree (protected, notetype);


--
-- Name: idx_notetype_media_references_media_id; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_notetype_media_references_media_id ON anki.notetype_media_references USING btree (media_id);


--
-- Name: idx_notifications_commit_user; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_notifications_commit_user ON anki.notifications USING btree (commit_id, user_id);


--
-- Name: idx_notifications_deck_created_at; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_notifications_deck_created_at ON anki.notifications USING btree (deck_id, created_at DESC);


--
-- Name: idx_notifications_user_read; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_notifications_user_read ON anki.notifications USING btree (user_id, is_read, created_at DESC);


--
-- Name: idx_tags_note_content_reviewed; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE UNIQUE INDEX idx_tags_note_content_reviewed ON anki.tags USING btree (note, content) WHERE (reviewed = true);


--
-- Name: idx_tags_search; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_tags_search ON anki.tags USING btree (note, reviewed, content);


--
-- Name: idx_tags_unreviewed; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_tags_unreviewed ON anki.tags USING btree (commit, note) WHERE (reviewed = false);


--
-- Name: idx_webhook_deliveries_claim; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_webhook_deliveries_claim ON anki.webhook_deliveries USING btree (next_attempt_at, id) WHERE (state = 'pending'::text);


--
-- Name: idx_webhook_deliveries_prune; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_webhook_deliveries_prune ON anki.webhook_deliveries USING btree (COALESCE(finished_at, created_at)) WHERE (state = ANY (ARRAY['done'::text, 'failed'::text]));


--
-- Name: idx_webhook_deliveries_running; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_webhook_deliveries_running ON anki.webhook_deliveries USING btree (claimed_at) WHERE (state = 'running'::text);


--
-- Name: idx_webhook_deliveries_webhook_id; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX idx_webhook_deliveries_webhook_id ON anki.webhook_deliveries USING btree (webhook_id);


--
-- Name: login_logs_user_id_occurred_at_idx; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX login_logs_user_id_occurred_at_idx ON anki.login_logs USING btree (user_id, occurred_at DESC);


--
-- Name: media_deck_idx; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX media_deck_idx ON anki.media USING btree (deck);


--
-- Name: media_files_hash_idx; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX media_files_hash_idx ON anki.media_files USING btree (hash);


--
-- Name: media_files_id_hash_cover_idx; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX media_files_id_hash_cover_idx ON anki.media_files USING btree (id) INCLUDE (hash);


--
-- Name: media_references_file_name_idx; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX media_references_file_name_idx ON anki.media_references USING btree (file_name);


--
-- Name: media_references_note_id_idx; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX media_references_note_id_idx ON anki.media_references USING btree (note_id);


--
-- Name: note_events_commit_idx; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX note_events_commit_idx ON anki.note_events USING btree (commit_id);


--
-- Name: note_events_note_created_idx; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX note_events_note_created_idx ON anki.note_events USING btree (note_id, created_at DESC);


--
-- Name: note_events_note_version_idx; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE UNIQUE INDEX note_events_note_version_idx ON anki.note_events USING btree (note_id, version);


--
-- Name: notes_guid_idx; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX notes_guid_idx ON anki.notes USING btree (guid);


--
-- Name: subscriptions_deck_id_idx; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX subscriptions_deck_id_idx ON anki.subscriptions USING btree (deck_id);


--
-- Name: subscriptions_deck_last_synced_idx; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX subscriptions_deck_last_synced_idx ON anki.subscriptions USING btree (deck_id, last_synced_at);


--
-- Name: ~calculated_stats-1f6cb044; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX "~calculated_stats-1f6cb044" ON anki.calculated_stats USING btree (retention, lapses DESC);


--
-- Name: ~card_deletion_suggestions-baa66cc5; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX "~card_deletion_suggestions-baa66cc5" ON anki.card_deletion_suggestions USING btree (commit);


--
-- Name: ~commits-3c37449c; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX "~commits-3c37449c" ON anki.commits USING btree (commit_id);


--
-- Name: ~decks-f001e354; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX "~decks-f001e354" ON anki.decks USING btree (parent);


--
-- Name: ~fields-7bc3f6ae; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX "~fields-7bc3f6ae" ON anki.fields USING btree (note);


--
-- Name: ~fields-baa66cc5; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX "~fields-baa66cc5" ON anki.fields USING btree (commit);


--
-- Name: ~maintainers-6d3da866; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX "~maintainers-6d3da866" ON anki.maintainers USING btree (user_id);


--
-- Name: ~media_references-1a7fc83d; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX "~media_references-1a7fc83d" ON anki.media_references USING btree (media_id);


--
-- Name: ~note_move_suggestions-xx; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX "~note_move_suggestions-xx" ON anki.note_move_suggestions USING btree (commit);


--
-- Name: ~notes-a15a5c5f; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX "~notes-a15a5c5f" ON anki.notes USING btree (deck) WHERE (NOT deleted);


--
-- Name: ~notes-b609ae4a; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX "~notes-b609ae4a" ON anki.notes USING btree (deck, last_update) WHERE (reviewed AND (NOT deleted));


--
-- Name: ~notetype-6de94a39; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX "~notetype-6de94a39" ON anki.notetype USING btree (owner);


--
-- Name: ~tags-baa66cc5; Type: INDEX; Schema: anki; Owner: postgres
--

CREATE INDEX "~tags-baa66cc5" ON anki.tags USING btree (commit);


--
-- Name: erasure_jobs_active_uniq; Type: INDEX; Schema: public; Owner: postgres
--

CREATE UNIQUE INDEX erasure_jobs_active_uniq ON public.erasure_jobs USING btree (user_id, deck_hash) WHERE (state = ANY (ARRAY['pending'::text, 'running'::text]));


--
-- Name: erasure_jobs_claimable_idx; Type: INDEX; Schema: public; Owner: postgres
--

CREATE INDEX erasure_jobs_claimable_idx ON public.erasure_jobs USING btree (requested_at) WHERE (state = ANY (ARRAY['pending'::text, 'running'::text]));


--
-- Name: idx_device_pair_sessions_code; Type: INDEX; Schema: public; Owner: postgres
--

CREATE UNIQUE INDEX idx_device_pair_sessions_code ON public.device_pair_sessions USING btree (code);


--
-- Name: idx_device_pair_sessions_expires_at; Type: INDEX; Schema: public; Owner: postgres
--

CREATE INDEX idx_device_pair_sessions_expires_at ON public.device_pair_sessions USING btree (expires_at);


--
-- Name: idx_device_pair_sessions_poll_hash; Type: INDEX; Schema: public; Owner: postgres
--

CREATE INDEX idx_device_pair_sessions_poll_hash ON public.device_pair_sessions USING btree (poll_token_hash);


--
-- Name: idx_passkey_credentials_user_id; Type: INDEX; Schema: public; Owner: postgres
--

CREATE INDEX idx_passkey_credentials_user_id ON public.passkey_credentials USING btree (user_id);


--
-- Name: idx_users_deleted_at; Type: INDEX; Schema: public; Owner: postgres
--

CREATE INDEX idx_users_deleted_at ON public.users USING btree (deleted_at) WHERE (deleted_at IS NOT NULL);


--
-- Name: idx_users_uuid; Type: INDEX; Schema: public; Owner: postgres
--

CREATE UNIQUE INDEX idx_users_uuid ON public.users USING btree (uuid);


--
-- Name: users normalize_username_trigger; Type: TRIGGER; Schema: public; Owner: postgres
--

CREATE TRIGGER normalize_username_trigger BEFORE INSERT OR UPDATE ON public.users FOR EACH ROW EXECUTE FUNCTION anki.normalize_username();


--
-- Name: auth_tokens auth_tokens_user_id_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.auth_tokens
    ADD CONSTRAINT auth_tokens_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: calculated_stats calculated_stats_note_id_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.calculated_stats
    ADD CONSTRAINT calculated_stats_note_id_fkey FOREIGN KEY (note_id) REFERENCES anki.notes(id) ON DELETE CASCADE;


--
-- Name: card_deletion_suggestions card_deletion_suggestions_commit_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.card_deletion_suggestions
    ADD CONSTRAINT card_deletion_suggestions_commit_fkey FOREIGN KEY (commit) REFERENCES anki.commits(commit_id) ON DELETE CASCADE;


--
-- Name: card_deletion_suggestions card_deletion_suggestions_note_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.card_deletion_suggestions
    ADD CONSTRAINT card_deletion_suggestions_note_fkey FOREIGN KEY (note) REFERENCES anki.notes(id) ON DELETE CASCADE;


--
-- Name: changelogs changelogs_deck_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.changelogs
    ADD CONSTRAINT changelogs_deck_fkey FOREIGN KEY (deck) REFERENCES anki.decks(id) ON DELETE CASCADE;


--
-- Name: commits commits_deck_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.commits
    ADD CONSTRAINT commits_deck_fkey FOREIGN KEY (deck) REFERENCES anki.decks(id) ON DELETE CASCADE;


--
-- Name: commits commits_user_id_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.commits
    ADD CONSTRAINT commits_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: decks deck_owner_constraint; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.decks
    ADD CONSTRAINT deck_owner_constraint FOREIGN KEY (owner) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: deck_retention_daily deck_retention_daily_deck_id_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.deck_retention_daily
    ADD CONSTRAINT deck_retention_daily_deck_id_fkey FOREIGN KEY (deck_id) REFERENCES anki.decks(id) ON DELETE CASCADE;


--
-- Name: deck_stats_daily deck_stats_daily_deck_id_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.deck_stats_daily
    ADD CONSTRAINT deck_stats_daily_deck_id_fkey FOREIGN KEY (deck_id) REFERENCES anki.decks(id) ON DELETE CASCADE;


--
-- Name: deck_webhooks deck_webhooks_deck_id_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.deck_webhooks
    ADD CONSTRAINT deck_webhooks_deck_id_fkey FOREIGN KEY (deck_id) REFERENCES anki.decks(id) ON DELETE CASCADE;


--
-- Name: decks decks_parent_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.decks
    ADD CONSTRAINT decks_parent_fkey FOREIGN KEY (parent) REFERENCES anki.decks(id) ON DELETE CASCADE;


--
-- Name: fields fields_commit_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.fields
    ADD CONSTRAINT fields_commit_fkey FOREIGN KEY (commit) REFERENCES anki.commits(commit_id) ON DELETE CASCADE;


--
-- Name: fields fields_note_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.fields
    ADD CONSTRAINT fields_note_fkey FOREIGN KEY (note) REFERENCES anki.notes(id) ON DELETE CASCADE;


--
-- Name: deck_subscriptions fk_base_deck; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.deck_subscriptions
    ADD CONSTRAINT fk_base_deck FOREIGN KEY (base_deck_id) REFERENCES anki.decks(id) ON DELETE CASCADE;


--
-- Name: note_inheritance fk_base_note; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.note_inheritance
    ADD CONSTRAINT fk_base_note FOREIGN KEY (base_note_id) REFERENCES anki.notes(id) ON DELETE CASCADE;


--
-- Name: subscription_field_policy fk_policy_base_deck; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.subscription_field_policy
    ADD CONSTRAINT fk_policy_base_deck FOREIGN KEY (base_deck_id) REFERENCES anki.decks(id) ON DELETE CASCADE;


--
-- Name: subscription_field_policy fk_policy_notetype; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.subscription_field_policy
    ADD CONSTRAINT fk_policy_notetype FOREIGN KEY (notetype_id) REFERENCES anki.notetype(id) ON DELETE CASCADE;


--
-- Name: subscription_field_policy fk_policy_sub_deck; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.subscription_field_policy
    ADD CONSTRAINT fk_policy_sub_deck FOREIGN KEY (subscriber_deck_id) REFERENCES anki.decks(id) ON DELETE CASCADE;


--
-- Name: deck_subscriptions fk_subscriber_deck; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.deck_subscriptions
    ADD CONSTRAINT fk_subscriber_deck FOREIGN KEY (subscriber_deck_id) REFERENCES anki.decks(id) ON DELETE CASCADE;


--
-- Name: note_inheritance fk_subscriber_note; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.note_inheritance
    ADD CONSTRAINT fk_subscriber_note FOREIGN KEY (subscriber_note_id) REFERENCES anki.notes(id) ON DELETE CASCADE;


--
-- Name: login_logs login_logs_user_id_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.login_logs
    ADD CONSTRAINT login_logs_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: maintainers maintainers_deck_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.maintainers
    ADD CONSTRAINT maintainers_deck_fkey FOREIGN KEY (deck) REFERENCES anki.decks(id) ON DELETE CASCADE;


--
-- Name: maintainers maintainers_user_id_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.maintainers
    ADD CONSTRAINT maintainers_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: media media_deck_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.media
    ADD CONSTRAINT media_deck_fkey FOREIGN KEY (deck) REFERENCES anki.decks(id) ON DELETE CASCADE;


--
-- Name: media_operations_log media_operations_log_user_id_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.media_operations_log
    ADD CONSTRAINT media_operations_log_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE SET NULL;


--
-- Name: media_references media_references_media_id_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.media_references
    ADD CONSTRAINT media_references_media_id_fkey FOREIGN KEY (media_id) REFERENCES anki.media_files(id) ON DELETE CASCADE;


--
-- Name: media_references media_references_note_id_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.media_references
    ADD CONSTRAINT media_references_note_id_fkey FOREIGN KEY (note_id) REFERENCES anki.notes(id) ON DELETE CASCADE;


--
-- Name: note_events note_events_actor_user_id_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.note_events
    ADD CONSTRAINT note_events_actor_user_id_fkey FOREIGN KEY (actor_user_id) REFERENCES public.users(id) ON DELETE SET NULL;


--
-- Name: note_events note_events_commit_id_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.note_events
    ADD CONSTRAINT note_events_commit_id_fkey FOREIGN KEY (commit_id) REFERENCES anki.commits(commit_id) ON DELETE CASCADE;


--
-- Name: note_events note_events_note_id_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.note_events
    ADD CONSTRAINT note_events_note_id_fkey FOREIGN KEY (note_id) REFERENCES anki.notes(id) ON DELETE CASCADE;


--
-- Name: note_move_suggestions note_move_suggestions_commit_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.note_move_suggestions
    ADD CONSTRAINT note_move_suggestions_commit_fkey FOREIGN KEY (commit) REFERENCES anki.commits(commit_id) ON DELETE CASCADE;


--
-- Name: note_move_suggestions note_move_suggestions_note_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.note_move_suggestions
    ADD CONSTRAINT note_move_suggestions_note_fkey FOREIGN KEY (note) REFERENCES anki.notes(id) ON DELETE CASCADE;


--
-- Name: note_move_suggestions note_move_suggestions_original_deck_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.note_move_suggestions
    ADD CONSTRAINT note_move_suggestions_original_deck_fkey FOREIGN KEY (original_deck) REFERENCES anki.decks(id) ON DELETE CASCADE;


--
-- Name: note_move_suggestions note_move_suggestions_target_deck_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.note_move_suggestions
    ADD CONSTRAINT note_move_suggestions_target_deck_fkey FOREIGN KEY (target_deck) REFERENCES anki.decks(id) ON DELETE CASCADE;


--
-- Name: note_stats note_stats_note_id_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.note_stats
    ADD CONSTRAINT note_stats_note_id_fkey FOREIGN KEY (note_id) REFERENCES anki.notes(id) ON DELETE CASCADE;


--
-- Name: notes notes_deck_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notes
    ADD CONSTRAINT notes_deck_fkey FOREIGN KEY (deck) REFERENCES anki.decks(id) ON DELETE CASCADE;


--
-- Name: notetype_field notetype_field_notetype_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notetype_field
    ADD CONSTRAINT notetype_field_notetype_fkey FOREIGN KEY (notetype) REFERENCES anki.notetype(id) ON DELETE CASCADE;


--
-- Name: notetype_media_references notetype_media_references_media_id_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notetype_media_references
    ADD CONSTRAINT notetype_media_references_media_id_fkey FOREIGN KEY (media_id) REFERENCES anki.media_files(id) ON DELETE CASCADE;


--
-- Name: notetype_media_references notetype_media_references_notetype_id_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notetype_media_references
    ADD CONSTRAINT notetype_media_references_notetype_id_fkey FOREIGN KEY (notetype_id) REFERENCES anki.notetype(id) ON DELETE CASCADE;


--
-- Name: notes notetype_note_constraint; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notes
    ADD CONSTRAINT notetype_note_constraint FOREIGN KEY (notetype) REFERENCES anki.notetype(id) ON DELETE CASCADE;


--
-- Name: notetype notetype_owner_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notetype
    ADD CONSTRAINT notetype_owner_fkey FOREIGN KEY (owner) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: notetype_template notetype_template_notetype_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notetype_template
    ADD CONSTRAINT notetype_template_notetype_fkey FOREIGN KEY (notetype) REFERENCES anki.notetype(id) ON DELETE CASCADE;


--
-- Name: notifications notifications_actor_user_id_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notifications
    ADD CONSTRAINT notifications_actor_user_id_fkey FOREIGN KEY (actor_user_id) REFERENCES public.users(id) ON DELETE SET NULL;


--
-- Name: notifications notifications_commit_fk; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notifications
    ADD CONSTRAINT notifications_commit_fk FOREIGN KEY (commit_id) REFERENCES anki.commits(commit_id) ON DELETE CASCADE;


--
-- Name: notifications notifications_deck_fk; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notifications
    ADD CONSTRAINT notifications_deck_fk FOREIGN KEY (deck_id) REFERENCES anki.decks(id) ON DELETE CASCADE;


--
-- Name: notifications notifications_user_fk; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.notifications
    ADD CONSTRAINT notifications_user_fk FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: optional_tags optional_tags_deck_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.optional_tags
    ADD CONSTRAINT optional_tags_deck_fkey FOREIGN KEY (deck) REFERENCES anki.decks(id) ON DELETE CASCADE;


--
-- Name: subscriptions subscriptions_deck_id_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.subscriptions
    ADD CONSTRAINT subscriptions_deck_id_fkey FOREIGN KEY (deck_id) REFERENCES anki.decks(id) ON DELETE CASCADE;


--
-- Name: tags tags_commit_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.tags
    ADD CONSTRAINT tags_commit_fkey FOREIGN KEY (commit) REFERENCES anki.commits(commit_id) ON DELETE CASCADE;


--
-- Name: tags tags_note_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.tags
    ADD CONSTRAINT tags_note_fkey FOREIGN KEY (note) REFERENCES anki.notes(id) ON DELETE CASCADE;


--
-- Name: user_quotas user_quotas_user_id_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.user_quotas
    ADD CONSTRAINT user_quotas_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: webhook_deliveries webhook_deliveries_webhook_id_fkey; Type: FK CONSTRAINT; Schema: anki; Owner: postgres
--

ALTER TABLE ONLY anki.webhook_deliveries
    ADD CONSTRAINT webhook_deliveries_webhook_id_fkey FOREIGN KEY (webhook_id) REFERENCES anki.deck_webhooks(id) ON DELETE CASCADE;


--
-- Name: device_pair_sessions device_pair_sessions_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.device_pair_sessions
    ADD CONSTRAINT device_pair_sessions_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: erasure_jobs erasure_jobs_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.erasure_jobs
    ADD CONSTRAINT erasure_jobs_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: passkey_credentials passkey_credentials_user_id_fkey; Type: FK CONSTRAINT; Schema: public; Owner: postgres
--

ALTER TABLE ONLY public.passkey_credentials
    ADD CONSTRAINT passkey_credentials_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id) ON DELETE CASCADE;


--
-- Name: SCHEMA public; Type: ACL; Schema: -; Owner: postgres
--

REVOKE USAGE ON SCHEMA public FROM PUBLIC;
GRANT ALL ON SCHEMA public TO PUBLIC;


--
-- PostgreSQL database dump complete
--

\unrestrict PQAYRWrYJRCRRHxwpWNOigRRUlrhoZRtbSKi6WXi0XKFjewH9OlwhnAzU23aRJO

