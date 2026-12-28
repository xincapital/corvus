"""Zero-LLM scheduled enqueue jobs for BriefVid's unified `ai_tasks` outbox.

Usage:
    python enqueue_jobs.py blog-trending
    python enqueue_jobs.py blog-catalog
    python enqueue_jobs.py blog-weekly
    python enqueue_jobs.py weekly
"""
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import random
import re
import sys
import tempfile

import psycopg2
import psycopg2.extras

from ai_tasks import BLOG_LOCALES, compute_week_start, enqueue_ai_tasks
from caption_downloader import MembersOnlyError, download_captions
import config

MIN_DURATION_SECONDS = 1200  # 20 minutes
REGIONS_TO_SAMPLE = 3
# Only fetch Gaming (20) and News&Politics (25) — others are dominated by Shorts
CONTENT_CATEGORIES = ["20", "25"]
REGION_MAP: dict[str, str] = {
    "en": "US", "zh": "HK", "zh-TW": "TW", "es": "MX",
    "fr": "FR", "de": "DE", "ja": "JP", "ko": "KR",
    "pt": "BR", "ar": "SA", "hi": "IN",
}
MAX_CATALOG_VIDEOS_PER_RUN = int(os.environ.get("MAX_CATALOG_VIDEOS_PER_RUN", "3"))
MAX_VIDEOS_PER_CATEGORY = 10
MAX_VIDEOS_PER_CHANNEL = 2


def parse_duration(iso8601: str) -> int:
    match = re.match(r"PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?", iso8601 or "")
    if not match:
        return 0
    return (
        int(match.group(1) or 0) * 3600
        + int(match.group(2) or 0) * 60
        + int(match.group(3) or 0)
    )


def slugify(title: str, video_id: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", (title or "").lower())
    slug = re.sub(r"-+", "-", slug)[:60].strip("-")
    letters = sum(c.isalpha() for c in slug)
    return slug if letters >= 3 else video_id


def _slugify_category(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")[:40]


def _slug_conflict_exists(conn, slug: str, locale: str = "en") -> bool:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT 1 FROM blog_posts WHERE slug = %s AND locale = %s LIMIT 1",
            (slug, locale),
        )
        return cur.fetchone() is not None


def _get_channel_category(conn, channel_id: str) -> str:
    if not channel_id:
        return "General"
    with conn.cursor() as cur:
        cur.execute(
            "SELECT category FROM channels WHERE channel_id = %s",
            (channel_id,),
        )
        row = cur.fetchone()
        return row[0] if row and row[0] else "General"


def _get_published_video_ids(conn) -> set[str]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT youtube_video_id FROM blog_posts WHERE is_published = TRUE"
        )
        return {r[0] for r in cur.fetchall() if r[0]}


def _fetch_trending_videos(region_code: str, category_id: str | None = None) -> list[dict]:
    if not config.YOUTUBE_DATA_API_KEYS:
        raise RuntimeError("YOUTUBE_DATA_API_KEYS is not configured")
    from googleapiclient.discovery import build

    youtube = build("youtube", "v3", developerKey=random.choice(config.YOUTUBE_DATA_API_KEYS))
    kwargs = {
        "part": "snippet,contentDetails,statistics",
        "chart": "mostPopular",
        "maxResults": 20,
        "regionCode": region_code,
    }
    if category_id:
        kwargs["videoCategoryId"] = category_id
    resp = youtube.videos().list(**kwargs).execute()
    videos = []
    for item in resp.get("items", []):
        snippet = item.get("snippet", {})
        videos.append({
            "id": item.get("id", ""),
            "title": snippet.get("title", ""),
            "channelId": snippet.get("channelId", ""),
            "channelTitle": snippet.get("channelTitle", ""),
            "publishedAt": snippet.get("publishedAt", ""),
            "duration": item.get("contentDetails", {}).get("duration", ""),
            "viewCount": item.get("statistics", {}).get("viewCount", "0"),
            "thumbnailUrl": snippet.get("thumbnails", {}).get("high", {}).get("url"),
        })
    return videos


def _ensure_video_in_db(conn, candidate: dict) -> bool:
    video_id = candidate["id"]
    with conn.cursor() as cur:
        cur.execute(
            "SELECT transcript_compressed FROM videos WHERE video_id = %s",
            (video_id,),
        )
        row = cur.fetchone()
        if row is not None and row[0]:
            return True

    channel_id = candidate.get("channelId", "")
    channel_title = candidate.get("channelTitle", "")
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO channels (channel_id, name)
            VALUES (%s, %s)
            ON CONFLICT (channel_id) DO NOTHING
            """,
            (channel_id, channel_title),
        )
    conn.commit()

    published_at_str = candidate.get("publishedAt", "")
    try:
        published_at = datetime.fromisoformat(published_at_str.replace("Z", "+00:00"))
    except (ValueError, AttributeError):
        published_at = datetime.now(timezone.utc)

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO videos (video_id, channel_id, title, published_at,
                                duration_seconds, view_count)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (video_id) DO NOTHING
            """,
            (
                video_id,
                channel_id,
                candidate["title"],
                published_at,
                parse_duration(candidate.get("duration", "PT0S")),
                int(candidate.get("viewCount", 0) or 0),
            ),
        )
    conn.commit()

    video_url = f"https://www.youtube.com/watch?v={video_id}"
    transcript_text = None
    with tempfile.TemporaryDirectory() as tmp_dir:
        try:
            result = download_captions(video_url, Path(tmp_dir))
            caption_file = result.get("caption_file")
            if caption_file:
                with open(caption_file, encoding="utf-8") as fh:
                    transcript_text = fh.read()
        except MembersOnlyError:
            print(f"  [blog-trending] SKIP {video_id}: members-only", file=sys.stderr)
            return False
        except Exception as e:
            print(f"  [blog-trending] SKIP {video_id}: transcript failed: {e}", file=sys.stderr)
            return False

    if not transcript_text:
        return False

    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE videos SET transcript_compressed = %s
            WHERE video_id = %s AND transcript_compressed IS NULL
            """,
            (transcript_text, video_id),
        )
    conn.commit()
    return True


def run_blog_trending(conn) -> int:
    published_ids = _get_published_video_ids(conn)
    sampled_regions = random.sample(list(REGION_MAP.values()), REGIONS_TO_SAMPLE)
    print(f"[blog-trending] sampled regions: {sampled_regions}")

    seen_ids: set[str] = set()
    selected: list[dict] = []
    for region in sampled_regions:
        for cat_id in CONTENT_CATEGORIES:
            try:
                videos = _fetch_trending_videos(region, cat_id)
            except Exception as e:
                print(f"  [blog-trending] SKIP {region} cat={cat_id}: {e}", file=sys.stderr)
                continue
            candidates = [
                v for v in videos
                if v["id"] not in seen_ids
                and v["id"] not in published_ids
                and parse_duration(v.get("duration", "PT0S")) >= MIN_DURATION_SECONDS
            ]
            if not candidates:
                try:
                    fallback = _fetch_trending_videos(region)
                    candidates = [
                        v for v in fallback
                        if v["id"] not in seen_ids
                        and v["id"] not in published_ids
                        and parse_duration(v.get("duration", "PT0S")) >= MIN_DURATION_SECONDS
                    ]
                except Exception as e:
                    print(f"  [blog-trending] fallback failed {region}: {e}", file=sys.stderr)
                    continue
            if not candidates:
                continue
            candidates.sort(key=lambda v: int(v.get("viewCount", 0) or 0), reverse=True)
            best = candidates[0]
            selected.append(best)
            seen_ids.add(best["id"])

    total = 0
    for cand in selected:
        video_id = cand["id"]
        if not _ensure_video_in_db(conn, cand):
            continue
        channel_category = _get_channel_category(conn, cand.get("channelId", ""))
        slug = slugify(cand["title"], video_id)
        if _slug_conflict_exists(conn, slug, "en"):
            slug = f"{slug}-{video_id[:6]}"
        queued = enqueue_ai_tasks(conn, [{
            "task_type": "blog_post",
            "source_key": slug,
            "source_language": None,
            "target_language": "*",
            "target_slug": slug,
            "blog_group_key": slug,
            "translate_title": True,
            "payload": {
                "source_kind": "trending",
                "video_id": video_id,
                "title": cand["title"],
                "tags": [channel_category, "Trending"],
                "channel_id": cand.get("channelId"),
                "channel_name": cand.get("channelTitle"),
                "channel_thumbnail_url": cand.get("thumbnailUrl"),
                "locales": BLOG_LOCALES,
            },
        }])
        total += queued
        print(f"  [blog-trending] DELEGATED {video_id}: slug={slug} (queued={queued})")
    print(f"[blog-trending] total tasks enqueued: {total}")
    return total


def run_blog_catalog(conn, limit: int | None = None) -> int:
    if limit is None:
        limit = MAX_CATALOG_VIDEOS_PER_RUN
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT DISTINCT ON (v.channel_id)
                   v.video_id,
                   v.title,
                   v.channel_id,
                   c.name AS channel_name,
                   c.thumbnail_url AS channel_thumbnail_url,
                   c.category AS channel_category,
                   v.view_count,
                   v.published_at
            FROM videos v
            INNER JOIN channels c ON c.channel_id = v.channel_id
            WHERE c.is_blog_source = TRUE
              AND v.published_at >= NOW() - INTERVAL '7 days'
              AND v.transcript_compressed IS NOT NULL
              AND NOT EXISTS (
                  SELECT 1 FROM blog_posts bp
                  WHERE bp.youtube_video_id = v.video_id
                    AND bp.is_published = TRUE
              )
            ORDER BY v.channel_id, v.view_count DESC NULLS LAST, v.published_at DESC
        """)
        candidates = [dict(r) for r in cur.fetchall()]

    candidates.sort(key=lambda c: int(c.get("view_count") or 0), reverse=True)
    if limit > 0 and len(candidates) > limit:
        candidates = candidates[:limit]

    total = 0
    for cand in candidates:
        video_id = cand["video_id"]
        slug = slugify(cand["title"], video_id)
        if _slug_conflict_exists(conn, slug, "en"):
            slug = f"{slug}-{video_id[:6]}"
        queued = enqueue_ai_tasks(conn, [{
            "task_type": "blog_post",
            "source_key": slug,
            "source_language": None,
            "target_language": "*",
            "target_slug": slug,
            "blog_group_key": slug,
            "translate_title": True,
            "payload": {
                "source_kind": "catalog",
                "video_id": video_id,
                "title": cand["title"],
                "tags": [cand["channel_category"], "catalog"],
                "channel_id": cand["channel_id"],
                "channel_name": cand["channel_name"],
                "channel_thumbnail_url": cand["channel_thumbnail_url"],
                "locales": BLOG_LOCALES,
            },
        }])
        total += queued
        print(f"  [blog-catalog] DELEGATED {video_id}: slug={slug} (queued={queued})")
    print(f"[blog-catalog] total tasks enqueued: {total}")
    return total


def run_blog_weekly(conn, week_start: datetime | None = None, week_end: datetime | None = None) -> int:
    ws = week_start or compute_week_start()
    we = week_end or (ws + timedelta(days=7))
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            "SELECT channel_id, name, category FROM channels WHERE is_blog_source = TRUE"
        )
        channels = [dict(r) for r in cur.fetchall()]

    groups: dict[str, list[str]] = {}
    for ch in channels:
        cat = ch.get("category") or "General"
        groups.setdefault(cat, []).append(ch["channel_id"])

    total = 0
    for category, channel_ids in groups.items():
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                WITH ranked AS (
                  SELECT
                    v.video_id, v.title, v.channel_id,
                    c.name AS channel_name,
                    s.content AS summary_content,
                    v.view_count,
                    ROW_NUMBER() OVER (
                      PARTITION BY v.channel_id
                      ORDER BY v.view_count DESC NULLS LAST, v.published_at DESC
                    ) AS rn
                  FROM videos v
                  INNER JOIN channels c ON c.channel_id = v.channel_id
                  LEFT JOIN summaries s ON s.video_id = v.video_id AND s.language = 'en'
                  WHERE v.channel_id = ANY(%s)
                    AND v.published_at >= %s
                    AND v.published_at < %s
                    AND v.transcript_compressed IS NOT NULL
                )
                SELECT video_id, title, channel_name, summary_content
                FROM ranked
                WHERE rn <= %s
                ORDER BY view_count DESC NULLS LAST
                LIMIT %s
                """,
                (channel_ids, ws, we, MAX_VIDEOS_PER_CHANNEL, MAX_VIDEOS_PER_CATEGORY),
            )
            videos = [
                {
                    "video_id": r["video_id"],
                    "title": r["title"],
                    "channel_name": r["channel_name"],
                    "summary_excerpt": r["summary_content"][:500] if r["summary_content"] else None,
                }
                for r in cur.fetchall()
            ]
        if not videos:
            continue
        slug_base = f"{_slugify_category(category)}-weekly-{ws.strftime('%Y-%m-%d')}"
        title_en = f"{category} Weekly Digest: {ws.strftime('%b %d, %Y')}"
        queued = enqueue_ai_tasks(conn, [{
            "task_type": "blog_weekly",
            "source_key": slug_base,
            "source_language": "en",
            "target_language": "*",
            "target_slug": slug_base,
            "blog_group_key": slug_base,
            "translate_title": True,
            "payload": {
                "category": category,
                "title_en": title_en,
                "tags": [category],
                "week_start": ws.isoformat(),
                "week_end": we.isoformat(),
                "locales": BLOG_LOCALES,
                "videos": videos,
            },
        }])
        total += queued
        print(f"  [blog-weekly] DELEGATED '{category}': slug_base={slug_base} (queued={queued})")
    print(f"[blog-weekly] total tasks enqueued: {total}")
    return total


def run_weekly_digest(conn, week_start: datetime | None = None, week_end: datetime | None = None) -> int:
    ws = week_start or compute_week_start()
    we = week_end or (ws + timedelta(days=7))
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT id, preferred_language
            FROM "user"
            WHERE digest_active = TRUE
              AND weekly_digest_enabled = TRUE
              AND deleted_at IS NULL
              AND plan_tier IN ('lite', 'pro')
        """)
        users = [dict(r) for r in cur.fetchall()]

    total = 0
    for u in users:
        user_id = u["id"]
        lang_code = u.get("preferred_language") or "en"
        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM weekly_digests WHERE user_id = %s AND week_start = %s",
                (user_id, ws),
            )
            if cur.fetchone():
                continue
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT DISTINCT ON (v.video_id)
                    ch.name AS channel_name,
                    v.video_id,
                    v.title,
                    s.content AS summary_content,
                    v.view_count,
                    v.published_at
                FROM channel_subscriptions cs
                INNER JOIN channels ch ON cs.channel_id = ch.channel_id
                INNER JOIN videos v ON v.channel_id = ch.channel_id
                INNER JOIN summaries s ON s.video_id = v.video_id
                WHERE cs.user_id = %s
                  AND v.editorial_only = FALSE
                  AND cs.is_active = TRUE
                  AND cs.is_paused_by_downgrade = FALSE
                  AND cs.content_state_initialized_at IS NOT NULL
                  AND (cs.content_activated_at IS NULL OR (v.published_at AT TIME ZONE 'UTC') > cs.content_activated_at)
                  AND v.published_at >= %s
                  AND v.published_at < %s
                ORDER BY v.video_id, v.view_count DESC NULLS LAST, v.published_at DESC
                LIMIT 50
                """,
                (user_id, ws, we),
            )
            videos = [
                {
                    "channel_name": r["channel_name"],
                    "video_id": r["video_id"],
                    "title": r["title"],
                    "summary_excerpt": r["summary_content"][:400],
                }
                for r in cur.fetchall()
            ]
        if not videos:
            continue
        source_key = f"{user_id}:{ws.strftime('%Y-%m-%d')}"
        queued = enqueue_ai_tasks(conn, [{
            "task_type": "weekly_digest",
            "source_key": source_key,
            "source_language": lang_code,
            "target_language": lang_code,
            "payload": {
                "user_id": user_id,
                "preferred_language": lang_code,
                "week_start": ws.isoformat(),
                "week_end": we.isoformat(),
                "video_count": len(videos),
                "videos": videos,
            },
        }])
        total += queued
        print(f"  [weekly] DELEGATED user {user_id} ({len(videos)} videos, queued={queued})")
    print(f"[weekly] total tasks enqueued: {total}")
    return total


def main() -> None:
    if len(sys.argv) < 2:
        print("Usage: python enqueue_jobs.py <blog-trending|blog-catalog|blog-weekly|weekly>", file=sys.stderr)
        sys.exit(1)
    mode = sys.argv[1]
    conn = psycopg2.connect(config.DATABASE_URL)
    try:
        if mode == "blog-trending":
            run_blog_trending(conn)
        elif mode == "blog-catalog":
            run_blog_catalog(conn)
        elif mode == "blog-weekly":
            run_blog_weekly(conn)
        elif mode == "weekly":
            run_weekly_digest(conn)
        else:
            print(f"Unknown mode: {mode}", file=sys.stderr)
            sys.exit(1)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
