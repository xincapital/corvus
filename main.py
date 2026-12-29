import argparse
import os
import re
import sys
import tempfile
import time
from pathlib import Path
import psycopg2
import config
from fetch_opinions import get_video_metadata, get_videos_from_channel
from caption_downloader import download_captions, MembersOnlyError
from ai_tasks import BLOG_LOCALES, enqueue_ai_tasks
from enqueue_jobs import _ensure_video_in_db, _get_channel_category, _slug_conflict_exists, slugify

_VIDEO_ID_RE = re.compile(r"^[A-Za-z0-9_-]{11}$")


_MAX_TRANSCRIPT_RETRIES = 5
# Total videos processed per run (new + retries combined). Prevents timeout on
# large backlogs. Override via MAX_VIDEOS_PER_RUN env var (0 = unlimited).
_MAX_VIDEOS_PER_RUN = int(os.environ.get("MAX_VIDEOS_PER_RUN", "150"))
# Cap newly processed videos per channel per run so high-volume channels
# (e.g. TEDx Talks) cannot starve other blog or subscribed channels.
# Override via MAX_VIDEOS_PER_CHANNEL env var (0 = unlimited).
_MAX_VIDEOS_PER_CHANNEL = int(os.environ.get("MAX_VIDEOS_PER_CHANNEL", "5"))
# Guarantee NULL-transcript retries always get slots even if new-video intake fills budget.
_MIN_RETRY_PER_RUN = int(os.environ.get("MIN_RETRY_PER_RUN", "20"))


def _connect_db():
    return psycopg2.connect(
        config.DATABASE_URL,
        keepalives=1,
        keepalives_idle=30,
        keepalives_interval=10,
        keepalives_count=5,
    )


class _ReconnectingCursor:
    def __init__(self, conn_wrapper):
        self._conn_wrapper = conn_wrapper
        self._ctx = None
        self._cursor = None

    def __enter__(self):
        self._ctx = self._conn_wrapper._conn.cursor()
        self._cursor = self._ctx.__enter__()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self._ctx is not None:
            return self._ctx.__exit__(exc_type, exc_val, exc_tb)
        return False

    def execute(self, *args, **kwargs):
        try:
            return self._cursor.execute(*args, **kwargs)
        except psycopg2.OperationalError:
            self._conn_wrapper.reconnect()
            self._ctx = self._conn_wrapper._conn.cursor()
            self._cursor = self._ctx.__enter__()
            return self._cursor.execute(*args, **kwargs)

    def fetchone(self):
        return self._cursor.fetchone()

    def fetchall(self):
        return self._cursor.fetchall()


class _ReconnectingConn:
    """Thin psycopg2 connection wrapper that enables reconnect on stale SSL/EOF errors."""

    def __init__(self, connect_fn=_connect_db):
        self._connect_fn = connect_fn
        self._conn = self._connect_fn()

    def reconnect(self):
        try:
            self._conn.close()
        except Exception:
            pass
        for delay in (1, 2, None):
            try:
                self._conn = self._connect_fn()
                return
            except psycopg2.OperationalError:
                if delay is None:
                    raise
                time.sleep(delay)

    def cursor(self):
        return _ReconnectingCursor(self)

    def commit(self):
        return self._conn.commit()

    def close(self):
        return self._conn.close()


def validate_video_id(video_id: str) -> bool:
    return bool(_VIDEO_ID_RE.match(video_id or ""))


def _existing_blog_task_or_post(conn, video_id: str) -> bool:
    """True when a blog_post task or a published blog post already covers video_id."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT 1 FROM ai_tasks
            WHERE task_type = 'blog_post' AND payload->>'video_id' = %s
            UNION ALL
            SELECT 1 FROM blog_posts
            WHERE youtube_video_id = %s AND is_published = TRUE
            LIMIT 1
            """,
            (video_id, video_id),
        )
        return cur.fetchone() is not None


def enqueue_manual_blog_post(conn, candidate: dict) -> int:
    """Idempotently enqueue the 11-language blog_post task for one video.

    Same payload shape as enqueue_jobs.run_blog_trending/run_blog_catalog.
    Returns 1 when a new task was queued, 0 when one already existed.
    """
    video_id = candidate["id"]
    if _existing_blog_task_or_post(conn, video_id):
        print(f"  [manual] blog_post already queued/published for {video_id}, skipping enqueue")
        return 0

    slug = slugify(candidate["title"], video_id)
    if _slug_conflict_exists(conn, slug, "en"):
        slug = f"{slug}-{video_id[:6]}"
    category = _get_channel_category(conn, candidate.get("channelId", ""))
    queued = enqueue_ai_tasks(conn, [{
        "task_type": "blog_post",
        "source_key": slug,
        "source_language": None,
        "target_language": "*",
        "target_slug": slug,
        "blog_group_key": slug,
        "translate_title": True,
        "payload": {
            "source_kind": "manual",
            "video_id": video_id,
            "title": candidate["title"],
            "tags": [category, "manual"],
            "channel_id": candidate.get("channelId"),
            "channel_name": candidate.get("channelTitle"),
            "channel_thumbnail_url": candidate.get("thumbnailUrl"),
            "locales": BLOG_LOCALES,
        },
    }])
    print(f"  [manual] DELEGATED {video_id}: slug={slug} (queued={queued})")
    return queued


def run_manual_video(conn, video_id: str) -> int:
    """Ingest one manually requested video and enqueue its blog_post task.

    Triggered via workflow_dispatch with a video_id input (write-access
    holders only). Idempotent: re-running for the same video neither
    re-downloads captions nor duplicates the ai_tasks row.
    """
    if not validate_video_id(video_id):
        print(f"[manual] invalid video_id: {video_id!r}", file=sys.stderr)
        return 2

    print(f"[manual] single-video ingestion requested: {video_id}")

    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT v.title, v.channel_id, v.transcript_compressed,
                   c.name, c.thumbnail_url
            FROM videos v
            LEFT JOIN channels c ON c.channel_id = v.channel_id
            WHERE v.video_id = %s
            """,
            (video_id,),
        )
        row = cur.fetchone()

    if row is not None and row[2]:
        print(f"[manual] {video_id} already in DB with transcript, skipping download")
        candidate = {
            "id": video_id,
            "title": row[0],
            "channelId": row[1],
            "channelTitle": row[3] or "",
            "thumbnailUrl": row[4],
        }
        enqueue_manual_blog_post(conn, candidate)
        return 0

    candidate = get_video_metadata(video_id)
    if candidate is None:
        print(f"[manual] video not found or not accessible: {video_id}", file=sys.stderr)
        return 1

    print(f"[manual] {candidate['title'][:80]} (channel: {candidate['channelTitle']})")
    if not _ensure_video_in_db(conn, candidate):
        print(
            f"[manual] transcript ingestion failed for {video_id} "
            "(members-only or no captions); no blog task enqueued",
            file=sys.stderr,
        )
        return 1

    enqueue_manual_blog_post(conn, candidate)
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="BriefVid transcript ingestion")
    parser.add_argument(
        "--video-id",
        default=os.environ.get("VIDEO_ID", ""),
        help="Ingest only this YouTube video ID and enqueue a blog_post task. "
             "Empty (default) runs the scheduled channel scan.",
    )
    args = parser.parse_args(argv)

    conn = _ReconnectingConn()

    if args.video_id:
        try:
            return run_manual_video(conn, args.video_id.strip())
        finally:
            conn.close()

    budget = _MAX_VIDEOS_PER_RUN  # remaining slots; None when unlimited

    try:
        channels = get_active_channels(conn)
        print(f"Found {len(channels)} active channels")

        for channel_id, last_fetched in channels:
            if budget is not None and budget <= 0:
                print(f"Video budget exhausted ({_MAX_VIDEOS_PER_RUN}), stopping new-video ingestion")
                break
            print(f"Processing channel: {channel_id}")
            processed = process_channel(
                conn,
                channel_id,
                last_fetched,
                limit=budget,
                per_channel_limit=_MAX_VIDEOS_PER_CHANNEL or None,
            )
            if budget is not None:
                budget -= processed

        retry_limit = max(budget, _MIN_RETRY_PER_RUN) if budget is not None else None
        retry_null_transcripts(conn, limit=retry_limit)
        return 0

    finally:
        conn.close()


def get_active_channels(conn):
    with conn.cursor() as cur:
        cur.execute("""
            SELECT c.channel_id, c.last_fetched
            FROM channels c
            WHERE c.is_blog_source = TRUE
               OR EXISTS (
                   SELECT 1 FROM channel_subscriptions cs
                   WHERE cs.channel_id = c.channel_id
                     AND cs.is_active = TRUE
                     AND cs.is_paused_by_downgrade = FALSE
               )
            ORDER BY
              CASE WHEN EXISTS (
                  SELECT 1 FROM channel_subscriptions cs
                  WHERE cs.channel_id = c.channel_id
                    AND cs.is_active = TRUE
                    AND cs.is_paused_by_downgrade = FALSE
              ) THEN 0 ELSE 1 END,
              c.last_fetched ASC NULLS FIRST
        """)
        return cur.fetchall()


def process_channel(conn, channel_id, last_fetched, limit=None, per_channel_limit=None) -> int:
    """Process new videos for a channel. Returns count of newly processed videos."""
    channel_url = f"https://www.youtube.com/channel/{channel_id}"
    last_fetched_str = last_fetched.isoformat() if last_fetched else None

    videos = get_videos_from_channel(channel_url, last_fetched_str)

    if not videos:
        print(f"  No new videos for {channel_id}")
        return 0

    cap = limit
    if per_channel_limit is not None:
        cap = per_channel_limit if cap is None else min(cap, per_channel_limit)

    print(f"  Found {len(videos)} candidate videos (cap={cap})")

    processed = 0
    with tempfile.TemporaryDirectory() as tmp_dir:
        for video in videos:
            if cap is not None and processed >= cap:
                break
            if process_video(conn, channel_id, video, tmp_dir):
                processed += 1

    with conn.cursor() as cur:
        cur.execute(
            "UPDATE channels SET last_fetched = NOW() WHERE channel_id = %s",
            (channel_id,)
        )
    conn.commit()
    print(f"  Updated last_fetched for {channel_id} (processed={processed})")
    return processed


def process_video(conn, channel_id, video, tmp_dir) -> bool:
    video_id = video['video_id']

    # Skip transcript download if the video is already in DB (either with a
    # transcript or awaiting retry via retry_null_transcripts). This keeps the
    # channel loop idempotent and lets last_fetched advance instead of looping
    # forever on previously failed videos after a timeout.
    with conn.cursor() as cur:
        cur.execute(
            """
            WITH promoted AS (
                UPDATE videos SET editorial_only = FALSE
                WHERE video_id = %s AND channel_id = %s AND editorial_only = TRUE
                RETURNING video_id
            )
            SELECT EXISTS (SELECT 1 FROM promoted) FROM videos WHERE video_id = %s
            """,
            (video_id, channel_id, video_id),
        )
        existing = cur.fetchone()
        if existing is not None:
            if existing[0]:
                conn.commit()
            print(f"  Skipping (already ingested): {video['title'][:60]}")
            return False

    print(f"  Processing video: {video['title'][:60]}")

    try:
        result = download_captions(video['url'], Path(tmp_dir))
        with open(result['caption_file'], encoding='utf-8') as fh:
            transcript_text = fh.read()
    except MembersOnlyError:
        print(f"    Skipped (members-only): {video_id}")
        return False
    except Exception as e:
        print(f"    Caption download failed, storing NULL transcript: {e}", file=sys.stderr)
        transcript_text = None

    with conn.cursor() as cur:
        cur.execute("""
            INSERT INTO videos (video_id, channel_id, title, description,
                                published_at, duration_seconds, transcript_compressed, view_count)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (video_id) DO UPDATE
            SET editorial_only = FALSE,
                transcript_compressed = COALESCE(videos.transcript_compressed, EXCLUDED.transcript_compressed)
            WHERE videos.editorial_only = TRUE AND videos.channel_id = EXCLUDED.channel_id
        """, (
            video_id,
            channel_id,
            video['title'],
            video.get('description'),
            video['published_at'],
            video['duration'],
            transcript_text,
            video.get('view_count'),
        ))
    conn.commit()
    return True


def retry_null_transcripts(conn, limit=None) -> None:
    """Re-fetch captions for videos with NULL transcript_compressed.

    Runs after new-video ingestion. For each video with a NULL transcript
    and fewer than _MAX_TRANSCRIPT_RETRIES attempts, tries to download real captions.
    On success: overwrites transcript_compressed and resets the counter.
    On failure: increments transcript_fetch_attempts.
    """
    with conn.cursor() as cur:
        cur.execute("""
            SELECT video_id
            FROM videos
            WHERE editorial_only = FALSE
              AND transcript_compressed IS NULL AND transcript_fetch_attempts < %s
            ORDER BY published_at DESC NULLS LAST
        """, (_MAX_TRANSCRIPT_RETRIES,))
        rows = cur.fetchall()

    candidates = [vid_id for (vid_id,) in rows]
    if not candidates:
        return

    if limit is not None:
        if limit <= 0:
            print(f"Video budget exhausted, skipping retry of {len(candidates)} NULL transcripts")
            return
        candidates = candidates[:limit]

    print(f"Retrying caption download for {len(candidates)} videos with NULL transcript")
    with tempfile.TemporaryDirectory() as tmp_dir:
        for video_id in candidates:
            video_url = f"https://www.youtube.com/watch?v={video_id}"
            try:
                result = download_captions(video_url, Path(tmp_dir))
                with open(result['caption_file'], encoding='utf-8') as fh:
                    transcript_text = fh.read()
                with conn.cursor() as cur:
                    cur.execute("""
                        UPDATE videos
                        SET transcript_compressed = %s, transcript_fetch_attempts = 0
                        WHERE video_id = %s
                    """, (transcript_text, video_id))
                conn.commit()
                print(f"  Re-fetched transcript for {video_id} ({len(transcript_text)} chars)")
            except MembersOnlyError:
                with conn.cursor() as cur:
                    cur.execute("DELETE FROM videos WHERE video_id = %s", (video_id,))
                conn.commit()
                print(f"  {video_id}: members-only/private, removed from DB")
            except Exception as e:
                with conn.cursor() as cur:
                    cur.execute("""
                        UPDATE videos
                        SET transcript_fetch_attempts = transcript_fetch_attempts + 1
                        WHERE video_id = %s
                    """, (video_id,))
                conn.commit()
                print(f"  Re-fetch failed for {video_id} (attempts incremented): {e}", file=sys.stderr)


if __name__ == "__main__":
    sys.exit(main())
