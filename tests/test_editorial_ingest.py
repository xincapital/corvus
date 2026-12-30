from datetime import datetime, timedelta, timezone
import os
from unittest.mock import MagicMock
from uuid import uuid4

import psycopg2
import pytest
from googleapiclient.errors import HttpError
from httplib2 import Response

os.environ.setdefault("DATABASE_URL", "unused")

from editorial_ingest import JRE_CHANNEL_ID, fetch_video_details, run_editorial, search_releases


def video(video_id, channel_id, at, title="Technical discussion"):
    return {
        "id": video_id,
        "snippet": {
            "publishedAt": at.isoformat(),
            "channelId": channel_id,
            "channelTitle": "Test channel",
            "title": title,
        },
        "contentDetails": {"duration": "PT4M"},
        "status": {"privacyStatus": "public"},
    }


def test_saturated_release_search_splits_window_and_deduplicates_boundary():
    youtube = MagicMock()
    start = datetime(2026, 12, 1, tzinfo=timezone.utc)
    end = start + timedelta(days=2)
    midpoint = start + timedelta(days=1)

    def page(**query):
        response = MagicMock()
        window = (query["publishedAfter"], query["publishedBefore"])
        assert query["part"] == "snippet"
        if window == (start.isoformat(), end.isoformat()):
            index = int(query["pageToken"] or 0)
            response.execute.return_value = {
                "items": [{"id": {"videoId": str(index * 50 + n)}} for n in range(50)],
                "nextPageToken": str(index + 1) if index < 9 else None,
            }
        elif window == (start.isoformat(), midpoint.isoformat()):
            response.execute.return_value = {"items": [{"id": {"videoId": "early"}}, {"id": {"videoId": "edge"}}]}
        else:
            assert window == (midpoint.isoformat(), end.isoformat())
            response.execute.return_value = {"items": [{"id": {"videoId": "edge"}}, {"id": {"videoId": "late"}}]}
        return response

    youtube.search.return_value.list.side_effect = page
    assert search_releases(youtube, "UCapproved", start, end) == {"early", "edge", "late"}
    assert youtube.search.return_value.list.call_count == 12


def test_video_api_error_reports_operation_status_and_reason_without_url_or_message():
    youtube = MagicMock()
    youtube.videos.return_value.list.return_value.execute.side_effect = HttpError(
        Response({"status": "403"}),
        b'{"error":{"message":"secret message","errors":[{"reason":"quotaExceeded"}]}}',
        uri="https://example.test/?key=secret-key",
    )
    with pytest.raises(RuntimeError, match=r"^videos\.list HTTP 403 \(quotaExceeded\)$"):
        list(fetch_video_details(youtube, ["episode"]))


@pytest.fixture
def database():
    dsn = os.getenv("CORVUS_EDITORIAL_TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("requires a disposable PostgreSQL database with BriefVid migrations")
    connection = psycopg2.connect(dsn)
    prefix = uuid4().hex
    try:
        yield connection, prefix
    finally:
        connection.rollback()
        with connection:
            with connection.cursor() as cur:
                scope = (prefix + "%",)
                cur.execute("DELETE FROM editorial_content WHERE subject_id LIKE %s", scope)
                cur.execute("DELETE FROM ai_tasks WHERE payload->>'video_id' LIKE %s", scope)
                cur.execute("DELETE FROM blog_posts WHERE youtube_video_id LIKE %s", scope)
                cur.execute("DELETE FROM editorial_episode_exceptions WHERE video_id LIKE %s", scope)
                cur.execute("DELETE FROM videos WHERE video_id LIKE %s", scope)
                cur.execute("DELETE FROM channels WHERE channel_id = %s", ("UC" + prefix,))
                cur.execute("DELETE FROM editorial_channels WHERE slug LIKE %s", scope)
        connection.close()


def test_backfill_resumes_after_interruption_and_scans_new_episodes(database):
    conn, prefix = database
    now = datetime(2026, 12, 28, 8, tzinfo=timezone.utc)
    channel_id, disabled = "UC" + prefix, "UCdisabled" + prefix
    edge = video(prefix + "-edge", channel_id, now - timedelta(days=60))
    edge["contentDetails"]["duration"] = "PT3H"
    too_long = video(prefix + "-long", channel_id, now)
    too_long["contentDetails"]["duration"] = "PT3H1S"
    cached = video(prefix + "-cached", channel_id, now - timedelta(days=1))
    old = video(prefix + "-old", channel_id, now - timedelta(days=60, seconds=1))
    trailer = video(prefix + "-trailer", channel_id, now, "Official trailer: new season")
    exception = video(prefix + "-jre", JRE_CHANNEL_ID, now - timedelta(days=90))
    long_exception = video(prefix + "-jre-long", JRE_CHANNEL_ID, now)
    long_exception["contentDetails"]["duration"] = "PT3H1S"
    new = video(prefix + "-new", channel_id, now + timedelta(hours=5))

    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO editorial_channels (channel_id, slug, category, enabled) VALUES "
            "(%s, %s, 'technology', true), (%s, %s, 'technology', false)",
            (channel_id, prefix, disabled, prefix + "-disabled"),
        )
        cur.execute("INSERT INTO editorial_episode_exceptions (video_id) VALUES (%s), (%s)",
                    (exception["id"], long_exception["id"]))
        cur.execute("INSERT INTO channels (channel_id, name) VALUES (%s, 'Existing')", (channel_id,))
        cur.execute(
            "INSERT INTO videos (video_id, channel_id, title, published_at, duration_seconds, transcript_compressed) "
            "VALUES (%s, %s, 'Previously ingested', %s, 240, 'Existing captions')",
            (cached["id"], channel_id, cached["snippet"]["publishedAt"]),
        )
        cur.execute(
            "INSERT INTO blog_posts (slug, locale, title, content, youtube_video_id, channel_id) "
            "VALUES (%s, 'ja', 'Existing', 'Preserve the body', %s, %s)",
            (prefix, cached["id"], channel_id),
        )
    conn.commit()

    scans = []
    downloads = []

    def uploads(channel, cutoff):
        scans.append((channel, cutoff))
        return [edge, old, cached, trailer, new, too_long]

    def exceptions(ids):
        assert set(ids) == {exception["id"], long_exception["id"]}
        return [exception, video(prefix + "-unapproved", JRE_CHANNEL_ID, now), long_exception]

    def captions(video_id):
        downloads.append(video_id)
        if video_id == exception["id"] and downloads.count(video_id) == 1:
            raise KeyboardInterrupt
        return "Transcript for " + video_id

    with pytest.raises(KeyboardInterrupt):
        run_editorial(conn, uploads, exceptions, captions, now)
    conn.rollback()
    run_editorial(conn, uploads, exceptions, captions, now + timedelta(days=1))
    run_editorial(conn, uploads, exceptions, captions, now + timedelta(days=2))
    assert too_long["id"] not in downloads
    assert long_exception["id"] not in downloads

    with conn.cursor() as cur:
        cur.execute(
            "SELECT video_id, editorial_only, transcript_compressed FROM videos WHERE video_id LIKE %s",
            (prefix + "%",),
        )
        videos = {video_id: (only, source) for video_id, only, source in cur.fetchall()}
        assert set(videos) == {row["id"] for row in (edge, cached, exception, new)}
        assert videos[cached["id"]] == (False, "Existing captions")
        assert all(videos[row["id"]][0] for row in (edge, exception, new))
        cur.execute(
            "SELECT payload->>'video_id', payload->>'reason' FROM ai_tasks "
            "WHERE payload->>'video_id' LIKE %s AND task_type = 'blog_post'",
            (prefix + "%",),
        )
        assert sorted(cur.fetchall()) == sorted([
            (edge["id"], "backfill"),
            (exception["id"], "backfill"), (new["id"], "new_episode"),
        ])
        cur.execute(
            "SELECT target_language FROM ai_tasks "
            "WHERE payload->>'video_id' = %s AND task_type = 'episode_highlights'",
            (cached["id"],),
        )
        assert cur.fetchall() == [("ja",)]
        cur.execute("SELECT slug, content FROM blog_posts WHERE youtube_video_id = %s", (cached["id"],))
        assert cur.fetchall() == [(prefix, "Preserve the body")]
        cur.execute(
            "SELECT count(*) FROM editorial_content WHERE requested_task_id IS NOT NULL AND subject_id LIKE %s",
            (prefix + "%",),
        )
        assert cur.fetchone() == (34,)
    assert set(channel for channel, _ in scans) == {channel_id}
    assert scans[0][1] == now - timedelta(days=60)
    assert downloads.count(edge["id"]) == 1
    assert cached["id"] not in downloads

    def set_source(source):
        with conn:
            with conn.cursor() as cur:
                cur.execute("UPDATE videos SET transcript_compressed = %s WHERE video_id = %s", (source, cached["id"]))

    set_source("Revised captions")
    assert run_editorial(conn, uploads, exceptions, captions, now + timedelta(days=3)) == 1
    set_source("Existing captions")
    assert run_editorial(conn, uploads, exceptions, captions, now + timedelta(days=4)) == 0
    with conn.cursor() as cur:
        cur.execute(
            "SELECT task.payload->>'reason' FROM editorial_content e "
            "JOIN ai_tasks task ON task.id = e.requested_task_id WHERE e.subject_id = %s",
            (cached["id"],),
        )
        assert cur.fetchall() == [("correction",)]


def test_queue_episodes_skips_highlights_already_published_for_same_revision(database):
    conn, prefix = database
    now = datetime(2026, 12, 30, 8, tzinfo=timezone.utc)
    channel_id = "UC" + prefix
    video_id = prefix + "-pub"
    with conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO editorial_channels (channel_id, slug, category, enabled) VALUES (%s, %s, 'politics', true)",
            (channel_id, prefix),
        )
        cur.execute("INSERT INTO channels (channel_id, name) VALUES (%s, 'Politics test')", (channel_id,))
        cur.execute(
            "INSERT INTO videos (video_id, channel_id, title, published_at, duration_seconds, transcript_compressed, editorial_only) "
            "VALUES (%s, %s, 'Published episode', %s, 1500, 'Revision one', true)",
            (video_id, channel_id, now.replace(tzinfo=None)),
        )
        cur.execute(
            "INSERT INTO editorial_episodes (video_id, reason, last_queued_input) "
            "VALUES (%s, 'new_episode', encode(sha256(convert_to('Revision one', 'UTF8')), 'hex') || ':')",
            (video_id,),
        )
        cur.execute(
            "INSERT INTO ai_tasks (task_type, source_key, target_language, status, payload) "
            "VALUES ('blog_post', %s, '*', 'done', jsonb_build_object('video_id', %s, 'source_kind', 'editorial', "
            "'input_version', encode(sha256(convert_to('Revision one', 'UTF8')), 'hex'))) RETURNING id",
            (video_id + ":rev1", video_id),
        )
        published_task_id = cur.fetchone()[0]
        cur.execute(
            "INSERT INTO blog_posts (slug, locale, title, content, youtube_video_id, channel_id, is_published) "
            "VALUES (%s, 'en', 'Published', 'Body', %s, %s, true), (%s, 'ja', 'Published', 'Body', %s, %s, true)",
            (prefix + "-en", video_id, channel_id, prefix + "-ja", video_id, channel_id),
        )
        # 'en' already has a published guide for Revision one; 'ja' does not.
        cur.execute(
            "INSERT INTO editorial_content (kind, subject_id, locale, requested_task_id, published_task_id, content, published_at) "
            "VALUES ('episode_highlights', %s, 'en', %s, %s, '{}'::jsonb, now())",
            (video_id, published_task_id, published_task_id),
        )

    from editorial_ingest import queue_episodes

    assert queue_episodes(conn, [video_id]) == 1
    with conn.cursor() as cur:
        cur.execute(
            "SELECT target_language, payload->>'reason' FROM ai_tasks "
            "WHERE task_type = 'episode_highlights' AND payload->>'video_id' = %s",
            (video_id,),
        )
        assert cur.fetchall() == [("ja", "backfill")]

    # Revising the transcript MUST enqueue fresh correction highlights for both locales.
    with conn, conn.cursor() as cur:
        cur.execute("UPDATE videos SET transcript_compressed = 'Revision two' WHERE video_id = %s", (video_id,))
    assert queue_episodes(conn, [video_id]) == 2
    with conn.cursor() as cur:
        cur.execute(
            "SELECT target_language, payload->>'reason' FROM ai_tasks "
            "WHERE task_type = 'episode_highlights' AND payload->>'video_id' = %s ORDER BY 1, 2",
            (video_id,),
        )
        assert cur.fetchall() == [("en", "correction"), ("ja", "backfill"), ("ja", "correction")]


def test_politics_episodes_under_20_minutes_are_skipped_while_20m_kept(database):
    conn, prefix = database
    now = datetime(2026, 12, 28, 8, tzinfo=timezone.utc)
    channel_id = "UC" + prefix
    short_clip = video(prefix + "-short", channel_id, now)
    short_clip["contentDetails"]["duration"] = "PT19M59S"
    exact_20m = video(prefix + "-20m", channel_id, now)
    exact_20m["contentDetails"]["duration"] = "PT20M"
    over_3h = video(prefix + "-over3h", channel_id, now)
    over_3h["contentDetails"]["duration"] = "PT3H1S"
    prestaged_short_id = prefix + "-prestaged-short"

    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO editorial_channels (channel_id, slug, category, enabled) VALUES (%s, %s, 'politics', true)",
            (channel_id, prefix),
        )
        cur.execute("INSERT INTO channels (channel_id, name) VALUES (%s, 'Politics test')", (channel_id,))
        cur.execute(
            "INSERT INTO videos (video_id, channel_id, title, published_at, duration_seconds, editorial_only) "
            "VALUES (%s, %s, 'Pre-staged short clip', %s, 1199, true)",
            (prestaged_short_id, channel_id, now.replace(tzinfo=None)),
        )
        cur.execute(
            "INSERT INTO editorial_episodes (video_id, reason) VALUES (%s, 'new_episode')",
            (prestaged_short_id,),
        )
    conn.commit()

    downloads = []

    def uploads(_channel, _cutoff):
        return [short_clip, exact_20m, over_3h]

    def captions(video_id):
        downloads.append(video_id)
        return "Transcript for " + video_id

    assert run_editorial(conn, uploads, lambda _ids: [], captions, now) == 1
    assert downloads == [exact_20m["id"]]
    with conn.cursor() as cur:
        cur.execute(
            "SELECT video_id FROM videos WHERE video_id LIKE %s ORDER BY video_id",
            (prefix + "%",),
        )
        assert [row[0] for row in cur.fetchall()] == sorted([exact_20m["id"], prestaged_short_id])
        cur.execute(
            "SELECT payload->>'video_id' FROM ai_tasks WHERE payload->>'video_id' LIKE %s",
            (prefix + "%",),
        )
        assert cur.fetchall() == [(exact_20m["id"],)]
