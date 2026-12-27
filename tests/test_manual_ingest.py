"""
Tests for manual single-video ingestion (workflow_dispatch video_id input).

Covers:
- validate_video_id format checks
- run_manual_video rejects invalid IDs without touching DB/network
- run_manual_video skips download when transcript already in DB, still enqueues
- run_manual_video fetches metadata + ensures transcript for new videos
- run_manual_video fails cleanly when video not found / transcript unavailable
- enqueue_manual_blog_post idempotency (existing task/post) and payload shape
"""

import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).parent.parent))
from main import enqueue_manual_blog_post, run_manual_video, validate_video_id

VIDEO_ID = "Ghu6Od2nCuA"


def _candidate():
    return {
        "id": VIDEO_ID,
        "title": "Anthropic & the Future of AI | Lex Fridman Podcast #507",
        "channelId": "UCSHZKyawb77ixDdsGog4iWA",
        "channelTitle": "Lex Fridman",
        "publishedAt": "2026-12-20T00:00:00Z",
        "duration": "PT2H33M49S",
        "viewCount": "123456",
        "thumbnailUrl": "https://example.com/channel.jpg",
    }


def _conn(fetchone=None):
    conn = MagicMock()
    cursor = MagicMock()
    conn.cursor.return_value.__enter__ = MagicMock(return_value=cursor)
    conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
    cursor.fetchone.return_value = fetchone
    return conn, cursor


class TestValidateVideoId:
    def test_accepts_canonical_ids(self):
        assert validate_video_id("Ghu6Od2nCuA")
        assert validate_video_id("a1_-B2c3D4e")

    def test_rejects_bad_ids(self):
        for bad in ["", "short", "waytoolongvideoid", "has space11", "https://youtu.be/x", None]:
            assert not validate_video_id(bad)


class TestRunManualVideo:
    def test_invalid_id_returns_2_without_db(self):
        conn, cursor = _conn()
        assert run_manual_video(conn, "not valid!") == 2
        cursor.execute.assert_not_called()

    def test_existing_transcript_skips_download_and_enqueues(self):
        row = ("Some Title", "UC123", "transcript text", "Chan", "https://t.jpg")
        conn, _ = _conn(fetchone=row)
        with patch("main.get_video_metadata") as meta, \
             patch("main._ensure_video_in_db") as ensure, \
             patch("main.enqueue_manual_blog_post", return_value=1) as enqueue:
            assert run_manual_video(conn, VIDEO_ID) == 0
        meta.assert_not_called()
        ensure.assert_not_called()
        cand = enqueue.call_args.args[1]
        assert cand["id"] == VIDEO_ID
        assert cand["title"] == "Some Title"
        assert cand["channelTitle"] == "Chan"

    def test_new_video_fetches_metadata_ensures_and_enqueues(self):
        conn, _ = _conn(fetchone=None)
        with patch("main.get_video_metadata", return_value=_candidate()) as meta, \
             patch("main._ensure_video_in_db", return_value=True) as ensure, \
             patch("main.enqueue_manual_blog_post", return_value=1) as enqueue:
            assert run_manual_video(conn, VIDEO_ID) == 0
        meta.assert_called_once_with(VIDEO_ID)
        ensure.assert_called_once()
        enqueue.assert_called_once()

    def test_null_transcript_row_still_goes_through_ensure(self):
        row = ("Some Title", "UC123", None, "Chan", None)
        conn, _ = _conn(fetchone=row)
        with patch("main.get_video_metadata", return_value=_candidate()), \
             patch("main._ensure_video_in_db", return_value=True) as ensure, \
             patch("main.enqueue_manual_blog_post", return_value=1):
            assert run_manual_video(conn, VIDEO_ID) == 0
        ensure.assert_called_once()

    def test_video_not_found_returns_1(self):
        conn, _ = _conn(fetchone=None)
        with patch("main.get_video_metadata", return_value=None), \
             patch("main.enqueue_manual_blog_post") as enqueue:
            assert run_manual_video(conn, VIDEO_ID) == 1
        enqueue.assert_not_called()

    def test_transcript_failure_returns_1_without_enqueue(self):
        conn, _ = _conn(fetchone=None)
        with patch("main.get_video_metadata", return_value=_candidate()), \
             patch("main._ensure_video_in_db", return_value=False), \
             patch("main.enqueue_manual_blog_post") as enqueue:
            assert run_manual_video(conn, VIDEO_ID) == 1
        enqueue.assert_not_called()


class TestEnqueueManualBlogPost:
    def test_skips_when_task_or_post_exists(self):
        conn, _ = _conn()
        with patch("main._existing_blog_task_or_post", return_value=True), \
             patch("main.enqueue_ai_tasks") as enqueue:
            assert enqueue_manual_blog_post(conn, _candidate()) == 0
        enqueue.assert_not_called()

    def test_enqueues_blog_cron_shaped_payload(self):
        conn, _ = _conn()
        with patch("main._existing_blog_task_or_post", return_value=False), \
             patch("main._slug_conflict_exists", return_value=False), \
             patch("main._get_channel_category", return_value="Technology"), \
             patch("main.enqueue_ai_tasks", return_value=1) as enqueue:
            assert enqueue_manual_blog_post(conn, _candidate()) == 1

        task = enqueue.call_args.args[1][0]
        assert task["task_type"] == "blog_post"
        assert task["target_language"] == "*"
        assert task["translate_title"] is False
        assert task["source_key"] == task["target_slug"] == task["blog_group_key"]
        assert task["source_key"].startswith("anthropic-the-future-of-ai")
        payload = task["payload"]
        assert payload["source_kind"] == "manual"
        assert payload["video_id"] == VIDEO_ID
        assert payload["channel_name"] == "Lex Fridman"
        assert payload["tags"] == ["Technology", "manual"]
        assert len(payload["locales"]) == 11
        assert "zh-TW" in payload["locales"]

    def test_slug_conflict_appends_video_id_prefix(self):
        conn, _ = _conn()
        with patch("main._existing_blog_task_or_post", return_value=False), \
             patch("main._slug_conflict_exists", return_value=True), \
             patch("main._get_channel_category", return_value="General"), \
             patch("main.enqueue_ai_tasks", return_value=1) as enqueue:
            enqueue_manual_blog_post(conn, _candidate())
        task = enqueue.call_args.args[1][0]
        assert task["source_key"].endswith(f"-{VIDEO_ID[:6]}")
