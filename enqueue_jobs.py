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
MAX_TRENDING_VIDEOS_PER_RUN = 3
# Only fetch Gaming (20) and News&Politics (25) — others are dominated by Shorts
CONTENT_CATEGORIES = ["20", "25"]
REGION_MAP: dict[str, str] = {
    "en": "US", "zh": "HK", "zh-TW": "TW", "es": "MX",
    "fr": "FR", "de": "DE", "ja": "JP", "ko": "KR",
    "pt": "BR", "ar": "SA", "hi": "IN",
}
# Blog-catalog selection (daily run_blog_catalog).
#
# Total cap per run; the category quotas below sum to the default (14).
# Setting the env var lower shrinks the run (category minimums are filled
# first, focus categories first, so a small cap degrades gracefully);
# setting it higher lets the backfill phase exceed the quotas.
MAX_CATALOG_VIDEOS_PER_RUN = int(os.environ.get("MAX_CATALOG_VIDEOS_PER_RUN", "14"))
# Per-category slot targets. Every category is guaranteed one slot when it
# has an eligible candidate (and the total cap allows); the extra slots are
# weighted toward the focus categories, with Politics/News held to one each
# so high-view politics/news channels cannot crowd out the rest.
CATALOG_CATEGORY_QUOTAS: dict[str, int] = {
    "Podcast": 3,
    "Technology": 3,
    "Finance": 3,
    "Education": 3,
    "Politics": 1,
    "News": 1,
}
# Fill order for minimums and extra slots: focus categories first.
CATALOG_CATEGORY_PRIORITY = list(CATALOG_CATEGORY_QUOTAS)
CATALOG_FOCUS_CATEGORIES = ("Podcast", "Technology", "Finance", "Education")
# Top-tier channels allowed up to CATALOG_QUALITY_CHANNEL_CAP videos in one
# run when their turn comes (everyone else is capped at 1). An explicit set
# is used rather than "all focus-category channels" so that, e.g., a
# high-volume entertainment podcast or a wire-service finance channel cannot
# take three slots just by sitting in a focus category. IDs verified
# against the channels table (is_blog_source) on 2026-12-28; channels that
# are renamed/removed simply never match.
CATALOG_QUALITY_CHANNEL_IDS: frozenset[str] = frozenset({
    "UCXl4i9dYBrFOabk0xGmbkRA",  # Dwarkesh Patel (Podcast)
    "UCSHZKyawb77ixDdsGog4iWA",  # Lex Fridman (Podcast)
    "UC-yRDvpR99LUc5l7i7jLzew",  # Bg2 Pod (Podcast)
    "UCyFqFYfTW2VoIQKylJ04Rtw",  # Acquired (Podcast)
    "UC9cn0TuPq4dnbTY-CBsm8XA",  # a16z (Podcast)
    "UC6t1O76G0jYXOAoYCm153dA",  # Lenny's Podcast (Podcast)
    "UCQ-rrUCsJLNjFdPtKq0YOfA",  # Founders Podcast (Podcast)
    "UCf0PBRjhf0rF8fWBIxTuoWA",  # 20VC with Harry Stebbings (Podcast)
    "UCSI7h9hydQ40K5MJHnCrQvw",  # No Priors (Podcast)
    "UCxBcwypKK-W3GHd_RZ9FZrQ",  # Latent Space (Podcast)
    "UCpQBb0fToph3jrDulwz1iUQ",  # Invest Like The Best (Podcast)
    "UCcefcZRL2oaA_uBNeo5UOWg",  # Y Combinator (Technology)
    "UCXZCJLdBC09xxGZ6gcdrc6A",  # OpenAI (Technology)
    "UCrDwWp7EBBv4NwvScIpBDOA",  # Anthropic (Technology)
    "UCWrF0oN6unbXrWsTN7RctTw",  # Sequoia Capital (Technology)
    "UCNJ1Ymd5yFuUPtn21xtRbbw",  # AI Explained (Technology)
    "UC1LpsuAUaKoMzzJSEt5WImw",  # Asianometry (Technology)
    "UC2D2CMWXMOVWx7giW1n3LIg",  # Andrew Huberman (Education)
    "UCAuUUnT6oDeKwE6v1NGQxug",  # TED (Education)
})
CATALOG_QUALITY_CHANNEL_CAP = 3
CATALOG_DEFAULT_CHANNEL_CAP = 1
# Rotation: a channel catalog-published within this many days is
# deprioritised behind channels that were not, so the same channel does not
# monopolise its category day after day. Kept well under the 7-day
# candidate window so a deprioritised channel's videos are still eligible
# once the cooldown lapses instead of expiring unseen.
CATALOG_ROTATION_COOLDOWN_DAYS = 3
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
    for cand in selected[:MAX_TRENDING_VIDEOS_PER_RUN]:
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


def _catalog_candidate_sort_key(cand: dict, now: datetime) -> tuple:
    """Within-category order: rotation first, then views.

    Channels catalog-published within the cooldown window sort behind
    channels that were not; within each tier, higher views win, then the
    channel that has waited longest since its last catalog post, then the
    newest video. ``video_id`` makes the order fully deterministic.
    """
    last = cand.get("last_catalog_published_at")
    if last is not None and last.tzinfo is None:
        last = last.replace(tzinfo=timezone.utc)
    recent = last is not None and last > now - timedelta(
        days=CATALOG_ROTATION_COOLDOWN_DAYS
    )
    published = cand.get("published_at")
    if published is not None and published.tzinfo is None:
        published = published.replace(tzinfo=timezone.utc)
    return (
        1 if recent else 0,
        -int(cand.get("view_count") or 0),
        last.timestamp() if last is not None else float("-inf"),
        -(published.timestamp() if published is not None else 0.0),
        cand.get("video_id") or "",
    )


def select_catalog_candidates(
    candidates: list[dict],
    limit: int,
    *,
    now: datetime | None = None,
    quotas: dict[str, int] | None = None,
    quality_channel_ids: frozenset[str] | None = None,
) -> list[dict]:
    """Pick one blog-catalog run's videos from eligible candidates.

    Pure function (no DB) so the quota rules are unit-testable. Candidates
    carry ``video_id``, ``channel_id``, ``channel_category``,
    ``view_count``, ``published_at`` and ``last_catalog_published_at``
    (the channel's most recent catalog blog post, or None).

    Phases, each bounded by ``limit`` (the total per-run cap):
      1. Minimums: one slot per known category, focus categories first.
      2. Quota fill: round-robin extra slots up to each category's quota
         (focus categories carry the extra weight; Politics/News stay at 1).
      3. Backfill: slots a category could not use (no eligible candidates)
         are redistributed round-robin, focus categories first; this also
         absorbs a ``limit`` raised above the quota sum.
      4. Candidates in unknown/other categories only fill slots still left.

    Throughout, a channel contributes at most
    ``CATALOG_QUALITY_CHANNEL_CAP`` videos if it is a quality channel,
    else ``CATALOG_DEFAULT_CHANNEL_CAP``.
    """
    if limit <= 0:
        return []
    now = now or datetime.now(timezone.utc)
    quotas = CATALOG_CATEGORY_QUOTAS if quotas is None else quotas
    quality = (
        CATALOG_QUALITY_CHANNEL_IDS
        if quality_channel_ids is None
        else quality_channel_ids
    )
    priority = [c for c in CATALOG_CATEGORY_PRIORITY if c in quotas]
    priority += [c for c in quotas if c not in priority]

    queues: dict[str, list[dict]] = {c: [] for c in priority}
    other: list[dict] = []
    seen_video_ids: set[str] = set()
    for cand in candidates:
        video_id = cand.get("video_id")
        if not video_id or video_id in seen_video_ids:
            continue
        seen_video_ids.add(video_id)
        category = cand.get("channel_category")
        if category in queues:
            queues[category].append(cand)
        else:
            other.append(cand)
    for queue in queues.values():
        queue.sort(key=lambda c: _catalog_candidate_sort_key(c, now))
    other.sort(key=lambda c: _catalog_candidate_sort_key(c, now))

    selected: list[dict] = []
    channel_counts: dict[str, int] = {}
    category_counts: dict[str, int] = {c: 0 for c in priority}

    def take(queue: list[dict], category: str | None = None) -> bool:
        for index, cand in enumerate(queue):
            channel_id = cand.get("channel_id") or ""
            cap = (
                CATALOG_QUALITY_CHANNEL_CAP
                if channel_id in quality
                else CATALOG_DEFAULT_CHANNEL_CAP
            )
            if channel_counts.get(channel_id, 0) >= cap:
                continue
            del queue[index]
            selected.append(cand)
            channel_counts[channel_id] = channel_counts.get(channel_id, 0) + 1
            if category is not None:
                category_counts[category] += 1
            return True
        return False

    # 1. Category minimums.
    for category in priority:
        if len(selected) >= limit:
            break
        take(queues[category], category)
    # 2. Quota fill, round-robin so a reduced limit spreads evenly.
    while len(selected) < limit:
        progressed = False
        for category in priority:
            if len(selected) >= limit:
                break
            if category_counts[category] < quotas[category] and take(
                queues[category], category
            ):
                progressed = True
        if not progressed:
            break
    # 3. Backfill unused slots beyond quota, focus categories first so a
    # category with no candidates that day does not hand its slot to a
    # second Politics/News video while focus supply remains.
    for group in (
        [c for c in priority if c in CATALOG_FOCUS_CATEGORIES],
        [c for c in priority if c not in CATALOG_FOCUS_CATEGORIES],
    ):
        while len(selected) < limit:
            progressed = False
            for category in group:
                if len(selected) >= limit:
                    break
                if take(queues[category], category):
                    progressed = True
            if not progressed:
                break
    # 4. Unknown/other categories fill only what is left.
    while len(selected) < limit and take(other):
        pass
    return selected


def run_blog_catalog(conn, limit: int | None = None) -> int:
    if limit is None:
        limit = MAX_CATALOG_VIDEOS_PER_RUN
    editorial_enabled = os.environ.get("EDITORIAL_INGEST_ENABLED", "true") == "true"
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT v.video_id,
                   v.title,
                   v.channel_id,
                   c.name AS channel_name,
                   c.thumbnail_url AS channel_thumbnail_url,
                   CASE a.category
                     WHEN 'long-podcast' THEN 'Podcast'
                     WHEN 'technology' THEN 'Technology'
                     WHEN 'finance' THEN 'Finance'
                     WHEN 'education' THEN 'Education'
                     WHEN 'politics' THEN 'Politics'
                     ELSE c.category
                   END AS channel_category,
                   a.enabled IS TRUE AS editorial,
                   v.view_count,
                   v.published_at,
                   last_catalog.published_at AS last_catalog_published_at
            FROM videos v
            INNER JOIN channels c ON c.channel_id = v.channel_id
            LEFT JOIN editorial_channels a ON a.channel_id = v.channel_id AND a.enabled
            LEFT JOIN editorial_episodes e ON e.video_id = v.video_id
            LEFT JOIN LATERAL (
                SELECT MAX(bp.published_at) AS published_at
                FROM blog_posts bp
                WHERE bp.channel_id = v.channel_id
                  AND bp.locale = 'en'
                  AND bp.is_published = TRUE
                  AND bp.tags @> ARRAY['catalog']::text[]
            ) last_catalog ON TRUE
            WHERE (
                (a.channel_id IS NULL AND c.is_blog_source AND NOT v.editorial_only)
                OR (%s AND a.enabled AND e.video_id IS NOT NULL
                    AND (a.category IS DISTINCT FROM 'politics' OR v.duration_seconds >= %s)
                    AND NULLIF(BTRIM(v.transcript_compressed), '') IS NOT NULL
                    AND e.last_queued_input IS DISTINCT FROM
                        encode(sha256(convert_to(v.transcript_compressed, 'UTF8')), 'hex') || ':'
                    AND NOT EXISTS (
                        SELECT 1 FROM ai_tasks t
                        WHERE t.task_type = 'blog_post' AND t.payload->>'video_id' = v.video_id
                          AND (t.payload->>'source_kind' IS DISTINCT FROM 'editorial'
                               OR t.status IN ('pending', 'processing'))
                    ))
              )
              AND v.published_at >= NOW() - INTERVAL '7 days'
              AND v.transcript_compressed IS NOT NULL
              AND NOT EXISTS (
                  SELECT 1 FROM blog_posts bp
                  WHERE bp.youtube_video_id = v.video_id
                    AND bp.is_published = TRUE
              )
        """, (editorial_enabled, MIN_DURATION_SECONDS))
        candidates = [dict(r) for r in cur.fetchall()]

    candidates = select_catalog_candidates(candidates, limit)
    by_category: dict[str, int] = {}
    for cand in candidates:
        category = cand.get("channel_category") or "General"
        by_category[category] = by_category.get(category, 0) + 1
    print(f"[blog-catalog] selected {len(candidates)} videos by category: {by_category}")

    total = 0
    editorial_ids = [cand["video_id"] for cand in candidates if cand.get("editorial")]
    if editorial_ids:
        from editorial_ingest import queue_episodes

        total += queue_episodes(conn, editorial_ids)
    for cand in candidates:
        if cand.get("editorial"):
            continue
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
        print(
            f"  [blog-catalog] DELEGATED {video_id}: slug={slug} "
            f"category={cand['channel_category']} channel={cand['channel_name']} "
            f"(queued={queued})"
        )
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
