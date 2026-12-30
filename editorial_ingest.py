"""Discover approved public episodes and enqueue editorial work (no LLM)."""
import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import re
import tempfile

import psycopg2
from googleapiclient.errors import HttpError

from ai_tasks import BLOG_LOCALES
from caption_downloader import download_captions
import config
from enqueue_jobs import parse_duration
from fetch_opinions import _youtube_client

JRE_CHANNEL_ID = "UCzQUP1qoWDoEbmsQxvdjxgQ"
LOOKBACK = timedelta(days=60)
OVERLAP = timedelta(days=2)
MAX_EPISODE_SECONDS = 3 * 60 * 60
MIN_POLITICS_EPISODE_SECONDS = 20 * 60
CAPTION_LIMIT = 12
QUEUE_LIMIT = 50
OBVIOUS_EXCERPT = re.compile(
    r"#shorts\b|^(?:(?:official\s+)?(?:trailer|teaser|clip)\b)|"
    r"(?:\s[|:–—-]\s|\()(?:official\s+)?(?:trailer|teaser|clip|shorts)\b",
    re.IGNORECASE,
)

EPISODE_TABLES = """
    FROM editorial_episodes e
    JOIN videos v ON v.video_id = e.video_id
    JOIN channels c ON c.channel_id = v.channel_id
    LEFT JOIN editorial_channels a ON a.channel_id = v.channel_id
    LEFT JOIN editorial_episode_exceptions x ON x.video_id = e.video_id
"""
# Shared predicate for source retrieval and queueing; revoking approval stops both.
APPROVED = (
    f"WHERE (a.enabled OR (v.channel_id = '{JRE_CHANNEL_ID}' AND x.video_id IS NOT NULL))"
    f" AND (a.category IS DISTINCT FROM 'politics' OR v.duration_seconds >= {MIN_POLITICS_EPISODE_SECONDS})"
)


def published_at(value):
    return datetime.fromisoformat(value).astimezone(timezone.utc)


class DiscoveryAPIError(RuntimeError):
    """Safe to log: the original HTTP exception can include the API key."""


def execute_discovery_request(request, operation):
    try:
        return request.execute()
    except HttpError as error:
        reason = "unknown"
        try:
            candidate = json.loads(error.content)["error"]["errors"][0]["reason"]
            if candidate in (
                "accessNotConfigured", "badRequest", "dailyLimitExceeded",
                "forbidden", "invalidFilters", "invalidParameter", "keyInvalid",
                "quotaExceeded", "rateLimitExceeded", "required", "userRateLimitExceeded",
            ):
                reason = candidate
        except (ValueError, KeyError, IndexError, TypeError):
            pass
        raise DiscoveryAPIError(f"{operation} HTTP {error.resp.status} ({reason})") from None


def fetch_video_details(youtube, video_ids):
    for start in range(0, len(video_ids), 50):
        request = youtube.videos().list(
            part="snippet,contentDetails,statistics,status",
            id=",".join(video_ids[start:start + 50]),
        )
        response = execute_discovery_request(request, "videos.list")
        yield from response.get("items", [])


def search_releases(youtube, channel_id, start, end):
    """Split a saturated search window before reading video metadata."""
    ids = []
    token = None
    while True:
        request = youtube.search().list(
            part="snippet", channelId=channel_id, type="video", order="date", maxResults=50,
            publishedAfter=start.isoformat(), publishedBefore=end.isoformat(), pageToken=token,
            fields="nextPageToken,items(id/videoId)",
        )
        response = execute_discovery_request(request, "search.list")
        ids.extend(item["id"]["videoId"] for item in response.get("items", []))
        if len(ids) >= 500:
            if end - start <= timedelta(seconds=1):
                raise ValueError(f"Saturated release window for {channel_id}")
            midpoint = start + (end - start) / 2
            return search_releases(youtube, channel_id, start, midpoint) | search_releases(
                youtube, channel_id, midpoint, end,
            )
        token = response.get("nextPageToken")
        if not token:
            return set(ids)


def fetch_uploads(youtube, channel_id, cutoff, now):
    ids = search_releases(youtube, channel_id, cutoff, now)
    return fetch_video_details(youtube, sorted(ids))


def stage_episode(cur, item, channel_id, cutoff, now, first_scan, category=None):
    snippet = item["snippet"]
    if (snippet["channelId"] != channel_id
            or item["status"]["privacyStatus"] != "public"
            or snippet.get("liveBroadcastContent", "none") != "none"
            or not snippet.get("publishedAt")):
        return
    date = published_at(snippet["publishedAt"])
    duration = parse_duration(item["contentDetails"].get("duration"))
    title = snippet["title"]
    if (date > now
            or (cutoff is not None and date < cutoff)
            or not 0 < duration <= MAX_EPISODE_SECONDS
            or (category == "politics" and duration < MIN_POLITICS_EPISODE_SECONDS)):
        return
    # Short technical episodes remain eligible; politics skips <20m; Agent checks ambiguous clips.
    if OBVIOUS_EXCERPT.search(title) or re.search(r"#shorts\b", snippet.get("description", ""), re.I):
        return
    video_id = item["id"]
    cur.execute(
        "INSERT INTO channels (channel_id, name) VALUES (%s, %s) ON CONFLICT DO NOTHING",
        (channel_id, snippet["channelTitle"]),
    )
    cur.execute(
        """
        INSERT INTO videos (video_id, channel_id, title, description, published_at,
                            duration_seconds, view_count, editorial_only)
        VALUES (%s, %s, %s, %s, %s, %s, %s, true) ON CONFLICT (video_id) DO NOTHING
        """,
        (video_id, channel_id, title, snippet.get("description"), date.replace(tzinfo=None),
         duration, int(item.get("statistics", {}).get("viewCount", 0) or 0)),
    )
    cur.execute(
        """
        INSERT INTO editorial_episodes (video_id, reason)
        SELECT video_id, %s FROM videos WHERE video_id = %s AND channel_id = %s
        ON CONFLICT (video_id) DO NOTHING
        """,
        ("backfill" if date <= first_scan else "new_episode", video_id, channel_id),
    )


def discover_episodes(conn, fetch_channel, fetch_exceptions, now):
    with conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE editorial_channels SET first_scan_at = %s
                WHERE enabled AND first_scan_at IS NULL
                """,
                (now,),
            )
            cur.execute(
                "SELECT channel_id, category, first_scan_at, scanned_through FROM editorial_channels WHERE enabled "
                "ORDER BY scanned_through NULLS FIRST, channel_id"
            )
            channels = cur.fetchall()
            cur.execute("SELECT video_id FROM editorial_episode_exceptions ORDER BY video_id")
            exceptions = [row[0] for row in cur.fetchall()]

    failed = []
    for channel_id, category, first_scan, scanned_through in channels:
        cutoff = first_scan - LOOKBACK
        if scanned_through:
            cutoff = max(cutoff, scanned_through - OVERLAP)
        try:
            items = list(fetch_channel(channel_id, cutoff))
        except Exception as error:
            detail = str(error) if isinstance(error, DiscoveryAPIError) else type(error).__name__
            print(f"[editorial] discovery failed for {channel_id}: {detail}")
            failed.append(channel_id)
            continue
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT 1 FROM editorial_channels WHERE channel_id = %s AND enabled FOR UPDATE",
                    (channel_id,),
                )
                if cur.fetchone() is None:
                    continue
                for item in items:
                    stage_episode(cur, item, channel_id, cutoff, now, first_scan, category=category)
                cur.execute(
                    "UPDATE editorial_channels SET scanned_through = GREATEST(scanned_through, %s) "
                    "WHERE channel_id = %s", (now, channel_id),
                )
    if exceptions:
        items = [item for item in fetch_exceptions(exceptions) if item["id"] in exceptions]
        with conn:
            with conn.cursor() as cur:
                for item in items:
                    cur.execute(
                        "SELECT 1 FROM editorial_episode_exceptions WHERE video_id = %s FOR SHARE",
                        (item["id"],),
                    )
                    if cur.fetchone():
                        stage_episode(cur, item, JRE_CHANNEL_ID, None, now, now)
    return failed


def read_captions(video_id):
    with tempfile.TemporaryDirectory() as directory:
        result = download_captions(f"https://www.youtube.com/watch?v={video_id}", Path(directory))
        return Path(result["caption_file"]).read_text(encoding="utf-8")


def fill_captions(conn, fetch_captions, now):
    with conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT v.video_id " + EPISODE_TABLES + APPROVED + """
                AND NULLIF(BTRIM(v.transcript_compressed), '') IS NULL
                AND (e.last_caption_attempt_at IS NULL OR e.last_caption_attempt_at < %s)
                ORDER BY (e.reason = 'new_episode') DESC, e.last_caption_attempt_at NULLS FIRST,
                         v.published_at DESC, v.video_id LIMIT %s
                """,
                (now - timedelta(hours=12), CAPTION_LIMIT),
            )
            videos = cur.fetchall()
    for (video_id,) in videos:
        try:
            transcript = fetch_captions(video_id)
        except Exception as error:
            print(f"[editorial] waiting for captions: {video_id} ({type(error).__name__})")
            transcript = None
        with conn:
            with conn.cursor() as cur:
                if transcript and transcript.strip():
                    cur.execute(
                        "UPDATE videos SET transcript_compressed = %s WHERE video_id = %s "
                        "AND NULLIF(BTRIM(transcript_compressed), '') IS NULL",
                        (transcript, video_id),
                    )
                else:
                    print(f"[editorial] no usable captions: {video_id}")
                cur.execute(
                    "UPDATE editorial_episodes SET last_caption_attempt_at = %s WHERE video_id = %s",
                    (now, video_id),
                )


def queue_task(cur, kind, source_key, locale, payload, output_locales, slug=None):
    cur.execute(
        """
        WITH queued AS (
            INSERT INTO ai_tasks (task_type, source_key, target_language, target_slug,
                                  blog_group_key, translate_title, payload)
            VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb)
            ON CONFLICT (task_type, source_key, target_language) DO NOTHING
            RETURNING id
        )
        INSERT INTO editorial_content (kind, subject_id, locale, requested_task_id)
        SELECT 'episode_highlights', %s, locales.locale, queued.id
        FROM queued CROSS JOIN unnest(%s::text[]) AS locales(locale)
        ON CONFLICT (kind, subject_id, locale)
        DO UPDATE SET requested_task_id = EXCLUDED.requested_task_id
        """,
        (kind, source_key, locale, slug, slug, slug is not None, json.dumps(payload),
         payload["video_id"], output_locales),
    )
    return bool(cur.rowcount)


def queue_episodes(conn, video_ids=None):
    with conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT v.video_id, v.title, v.channel_id, c.name, c.thumbnail_url,
                       a.category, v.editorial_only, e.reason, e.last_queued_input,
                       source.revision, article.locales
                """ + EPISODE_TABLES + """
                    CROSS JOIN LATERAL (
                        SELECT encode(sha256(convert_to(v.transcript_compressed, 'UTF8')), 'hex') AS revision
                    ) source
                    CROSS JOIN LATERAL (
                        SELECT ARRAY(SELECT DISTINCT b.locale FROM blog_posts b
                                     WHERE b.youtube_video_id = v.video_id AND b.is_published
                                     ORDER BY b.locale) AS locales
                    ) article
                """ + APPROVED + """
                  AND (%s::text[] IS NULL OR v.video_id = ANY(%s::text[]))
                  AND NULLIF(BTRIM(v.transcript_compressed), '') IS NOT NULL
                  AND e.last_queued_input IS DISTINCT FROM
                      source.revision || ':' || array_to_string(article.locales, ',')
                  AND (cardinality(article.locales) > 0 OR NOT EXISTS (
                      SELECT 1 FROM ai_tasks WHERE task_type = 'blog_post'
                          AND payload->>'video_id' = v.video_id
                          AND payload->>'source_kind' = 'editorial' AND status IN ('pending', 'processing')
                  ))
                ORDER BY (e.reason = 'new_episode') DESC, v.published_at DESC, v.video_id
                LIMIT %s FOR UPDATE OF v, e
                """,
                (video_ids, video_ids, QUEUE_LIMIT if video_ids is None else len(video_ids)),
            )
            count = 0
            for row in cur.fetchall():
                (video_id, title, channel_id, channel_name, thumbnail, category, only,
                 reason, previous_input, revision, locales) = row
                if previous_input and previous_input.split(":", 1)[0] != revision:
                    reason = "correction"
                elif locales:
                    reason = "backfill"
                payload = {
                    "video_id": video_id, "input_version": revision,
                    "reason": reason,
                    "channel_id": channel_id,
                    "approval": "episode_exception" if channel_id == JRE_CHANNEL_ID else "channel",
                }
                source_key = f"{video_id}:{revision}"
                for locale in locales:
                    if locale in BLOG_LOCALES:
                        cur.execute(
                            """
                            SELECT 1 FROM editorial_content ec
                            JOIN ai_tasks t ON t.id = ec.published_task_id
                            WHERE ec.kind = 'episode_highlights'
                              AND ec.subject_id = %s
                              AND ec.locale = %s
                              AND ec.published_at IS NOT NULL
                              AND t.payload->>'input_version' = %s
                            LIMIT 1
                            """,
                            (video_id, locale, revision),
                        )
                        if cur.fetchone():
                            continue
                        count += queue_task(cur, "episode_highlights", source_key, locale, payload, [locale])
                if not locales:
                    cur.execute(
                        """
                        SELECT EXISTS (SELECT 1 FROM blog_posts WHERE youtube_video_id = %s)
                            OR EXISTS (SELECT 1 FROM ai_tasks WHERE task_type = 'blog_post'
                                AND payload->>'video_id' = %s
                                AND (payload->>'source_kind' IS DISTINCT FROM 'editorial'
                                     OR status IN ('pending', 'processing')))
                        """,
                        (video_id, video_id),
                    )
                    already_owned = cur.fetchone()[0]
                    slug = f"youtube-episode-{video_id}"
                    if not already_owned:
                        cur.execute("SELECT 1 FROM blog_posts WHERE slug = %s LIMIT 1", (slug,))
                        if cur.fetchone():
                            print(f"[editorial] existing article owns slug: {slug}")
                        else:
                            payload.update(
                                source_kind="editorial", title=title, channel_name=channel_name,
                                channel_thumbnail_url=thumbnail,
                                tags=["Politics" if category == "politics" else category or "technology"],
                                locales=BLOG_LOCALES, editorial_only=only,
                            )
                            count += queue_task(cur, "blog_post", source_key, "*", payload, BLOG_LOCALES, slug)
                cur.execute(
                    "UPDATE editorial_episodes SET last_queued_input = %s WHERE video_id = %s",
                    (revision + ":" + ",".join(locales), video_id),
                )
            return count


def queue_channel_curation(conn):
    with conn, conn.cursor() as cur:
        # Serialize overlapping scheduled/manual checks, including first-time rows.
        cur.execute("SELECT pg_advisory_xact_lock(hashtext('corvus.channel_curation'))")
        cur.execute(
            """
            WITH changed AS (
              SELECT i.*, i.fingerprint || ':' || COALESCE(t.id::text, 'initial') AS version
              FROM public.editorial_curation_inputs i
              LEFT JOIN editorial_content e ON e.kind = 'channel_curation'
                AND e.subject_id = i.channel_id AND e.locale = i.locale
              LEFT JOIN ai_tasks t ON t.id = e.requested_task_id
              WHERE t.payload->>'candidate_fingerprint' IS DISTINCT FROM i.fingerprint
                OR (t.status = 'done' AND t.error_message = 'editorial_skipped_superseded')
            ), queued AS (
              INSERT INTO ai_tasks (task_type, source_key, target_language, payload)
              SELECT 'channel_curation', channel_id || ':' || version, locale,
                jsonb_build_object('channel_id', channel_id, 'input_version', version,
                  'candidate_fingerprint', fingerprint, 'video_ids', video_ids)
              FROM changed
              ON CONFLICT (task_type, source_key, target_language) DO NOTHING
              RETURNING id, target_language, payload
            )
            INSERT INTO editorial_content (kind, subject_id, locale, requested_task_id)
            SELECT 'channel_curation', payload->>'channel_id', target_language, id FROM queued
            ON CONFLICT (kind, subject_id, locale)
            DO UPDATE SET requested_task_id = EXCLUDED.requested_task_id
            """
        )
        return cur.rowcount


def run_editorial(conn, fetch_channel, fetch_exceptions, fetch_captions, now):
    failed = discover_episodes(conn, fetch_channel, fetch_exceptions, now)
    fill_captions(conn, fetch_captions, now)
    count = queue_episodes(conn)
    print(f"[editorial] enqueued {count} tasks")
    if failed:
        raise RuntimeError(f"Discovery incomplete for {len(failed)} approved channels")
    return count


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--curation", action="store_true", help="check weekly curation snapshots only")
    args = parser.parse_args()
    conn = psycopg2.connect(config.DATABASE_URL)
    try:
        if args.curation:
            print(f"[curation] enqueued {queue_channel_curation(conn)} tasks")
        else:
            youtube = _youtube_client()
            now = datetime.now(timezone.utc)
            run_editorial(
                conn,
                lambda channel_id, cutoff: fetch_uploads(youtube, channel_id, cutoff, now),
                lambda ids: fetch_video_details(youtube, ids),
                read_captions,
                now,
            )
    finally:
        conn.close()
