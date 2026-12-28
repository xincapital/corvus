"""Unit tests for zero-LLM `ai_tasks` enqueue helpers and jobs."""
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

from ai_tasks import BLOG_LOCALES, compute_week_start, enqueue_ai_tasks
import enqueue_jobs


def _mock_conn(fetchone_side_effect=None, fetchall_side_effect=None):
    conn = MagicMock()
    cur = MagicMock()
    cur.__enter__ = MagicMock(return_value=cur)
    cur.__exit__ = MagicMock(return_value=False)
    cur.rowcount = 1
    if fetchone_side_effect is not None:
        cur.fetchone.side_effect = fetchone_side_effect
    else:
        cur.fetchone.return_value = None
    if fetchall_side_effect is not None:
        cur.fetchall.side_effect = fetchall_side_effect
    else:
        cur.fetchall.return_value = []
    conn.cursor.return_value = cur
    return conn, cur


def test_compute_week_start_returns_monday_utc():
    sunday = datetime(2026, 12, 27, 15, 30, tzinfo=timezone.utc)
    assert compute_week_start(sunday) == datetime(2026, 12, 21, 0, 0, tzinfo=timezone.utc)


def test_enqueue_ai_tasks_idempotent():
    conn, cur = _mock_conn()
    count = enqueue_ai_tasks(conn, [{
        "task_type": "blog_post",
        "source_key": "slug-1",
        "target_language": "*",
        "target_slug": "slug-1",
        "blog_group_key": "slug-1",
        "translate_title": False,
        "payload": {"video_id": "v1"},
    }])
    assert count == 1
    sql = cur.execute.call_args[0][0]
    assert "ON CONFLICT (task_type, source_key, target_language) DO NOTHING" in sql
    conn.commit.assert_called_once()


def test_run_blog_catalog_enqueues_sorted_top_candidates():
    candidates = [
        {"video_id": "v1", "title": "Low", "channel_id": "c1", "channel_name": "C1", "channel_thumbnail_url": None, "channel_category": "Tech", "view_count": 100},
        {"video_id": "v2", "title": "High Views", "channel_id": "c2", "channel_name": "C2", "channel_thumbnail_url": None, "channel_category": "Finance", "view_count": 9000},
    ]
    conn, _ = _mock_conn(fetchall_side_effect=[candidates])
    with (
        patch("enqueue_jobs._slug_conflict_exists", return_value=False),
        patch("enqueue_jobs.enqueue_ai_tasks", return_value=1) as mock_enqueue,
    ):
        total = enqueue_jobs.run_blog_catalog(conn, limit=1)

    assert total == 1
    task = mock_enqueue.call_args[0][1][0]
    assert task["task_type"] == "blog_post"
    assert task["target_language"] == "*"
    assert task["translate_title"] is True
    assert task["payload"]["video_id"] == "v2"
    assert task["payload"]["source_kind"] == "catalog"
    assert task["payload"]["locales"] == BLOG_LOCALES


def test_run_blog_trending_enqueues_blog_post_task():
    fake_video = {
        "id": "vid_t1",
        "title": "Trending Video",
        "duration": "PT40M",
        "viewCount": "50000",
        "channelId": "ch1",
        "channelTitle": "Channel",
        "thumbnailUrl": "https://img",
    }
    conn, _ = _mock_conn()
    with (
        patch("enqueue_jobs.REGIONS_TO_SAMPLE", 1),
        patch("enqueue_jobs.CONTENT_CATEGORIES", ["25"]),
        patch("enqueue_jobs._get_published_video_ids", return_value=set()),
        patch("enqueue_jobs._fetch_trending_videos", return_value=[fake_video]),
        patch("enqueue_jobs._ensure_video_in_db", return_value=True),
        patch("enqueue_jobs._get_channel_category", return_value="News"),
        patch("enqueue_jobs._slug_conflict_exists", return_value=False),
        patch("enqueue_jobs.enqueue_ai_tasks", return_value=1) as mock_enqueue,
    ):
        total = enqueue_jobs.run_blog_trending(conn)

    assert total == 1
    task = mock_enqueue.call_args[0][1][0]
    assert task["translate_title"] is True
    assert task["payload"]["source_kind"] == "trending"
    assert task["payload"]["tags"] == ["News", "Trending"]


def test_run_blog_weekly_enqueues_task():
    ws = datetime(2026, 12, 21, tzinfo=timezone.utc)
    channels = [{"channel_id": "c1", "name": "Macro", "category": "Finance"}]
    videos = [{"video_id": "v1", "title": "Rates", "channel_name": "Macro", "summary_content": "Excerpt"}]
    conn, _ = _mock_conn(fetchall_side_effect=[channels, videos])
    with patch("enqueue_jobs.enqueue_ai_tasks", return_value=1) as mock_enqueue:
        total = enqueue_jobs.run_blog_weekly(conn, week_start=ws)

    assert total == 1
    task = mock_enqueue.call_args[0][1][0]
    assert task["task_type"] == "blog_weekly"
    assert task["source_key"] == "finance-weekly-2026-12-21"
    assert task["translate_title"] is True
    assert task["payload"]["videos"][0]["video_id"] == "v1"


def test_run_weekly_digest_enqueues_task():
    ws = datetime(2026, 12, 21, tzinfo=timezone.utc)
    users = [{"id": "u1", "preferred_language": "zh-TW"}]
    videos = [{"channel_name": "Ch", "video_id": "v1", "title": "T", "summary_content": "S"}]
    conn, _ = _mock_conn(fetchone_side_effect=[None], fetchall_side_effect=[users, videos])
    with patch("enqueue_jobs.enqueue_ai_tasks", return_value=1) as mock_enqueue:
        total = enqueue_jobs.run_weekly_digest(conn, week_start=ws)

    assert total == 1
    task = mock_enqueue.call_args[0][1][0]
    assert task["task_type"] == "weekly_digest"
    assert task["source_key"] == "u1:2026-12-21"
    assert task["target_language"] == "zh-TW"
    assert task["payload"]["video_count"] == 1


def test_slugify_nonlatin_title_falls_back_to_video_id():
    assert (
        enqueue_jobs.slugify(
            "산악회 복귀 기념, 한동숙 로아 연대기 몰아보기 1화", "Q2j164el6OM"
        )
        == "Q2j164el6OM"
    )
    assert (
        enqueue_jobs.slugify(
            "와...리뷰 말 안된다;; 리뷰 3000개중 2999개가 극찬인 ≪죽을 때까지 술 마시는 게임≫",
            "uZtSHz0aiTA",
        )
        == "uZtSHz0aiTA"
    )


def test_slugify_english_title_unchanged():
    assert (
        enqueue_jobs.slugify("How AI Changes Everything", "Q2j164el6OM")
        == "how-ai-changes-everything"
    )


def test_slugify_pure_numeric_title_falls_back_to_video_id():
    assert enqueue_jobs.slugify("2026", "abcDEF12345") == "abcDEF12345"


def test_slugify_mixed_title_keeps_latin_part():
    assert (
        enqueue_jobs.slugify("서울 OpenAI 발표 2026", "Q2j164el6OM")
        == "openai-2026"
    )
