"""Unit tests for zero-LLM `ai_tasks` enqueue helpers and jobs."""
from collections import Counter
from datetime import datetime, timedelta, timezone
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
    sql, params = conn.cursor.return_value.__enter__.return_value.execute.call_args[0]
    assert "a.category IS DISTINCT FROM 'politics' OR v.duration_seconds >= %s" in sql
    assert params[1] == enqueue_jobs.MIN_DURATION_SECONDS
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


def test_run_blog_trending_processes_at_most_three_videos():
    def fetch_trending(region, category):
        return [{"id": f"{region}-{category}", "title": f"{region}-{category}",
                 "duration": "PT40M", "viewCount": "50000"}]

    conn, _ = _mock_conn()
    with (
        patch("enqueue_jobs.random.sample", return_value=["US", "JP", "TW"]),
        patch("enqueue_jobs._get_published_video_ids", return_value=set()),
        patch("enqueue_jobs._fetch_trending_videos", side_effect=fetch_trending),
        patch("enqueue_jobs._ensure_video_in_db", return_value=True) as ensure_video,
        patch("enqueue_jobs._slug_conflict_exists", return_value=False),
        patch("enqueue_jobs.enqueue_ai_tasks", return_value=1),
    ):
        assert enqueue_jobs.run_blog_trending(conn) == 3

    assert [call.args[1]["id"] for call in ensure_video.call_args_list] == ["US-20", "US-25", "JP-20"]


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
# --- blog-catalog category quota selection ---------------------------------

_CATALOG_NOW = datetime(2026, 12, 28, 4, 0, tzinfo=timezone.utc)


def _catalog_cand(video_id, channel_id, category, views, *, last_catalog=None):
    return {
        "video_id": video_id,
        "title": video_id,
        "channel_id": channel_id,
        "channel_name": channel_id,
        "channel_thumbnail_url": None,
        "channel_category": category,
        "view_count": views,
        "published_at": _CATALOG_NOW - timedelta(days=1),
        "last_catalog_published_at": last_catalog,
    }


def _select(candidates, limit=14, **kwargs):
    return enqueue_jobs.select_catalog_candidates(
        candidates, limit, now=_CATALOG_NOW, **kwargs
    )


def test_catalog_every_category_gets_a_slot_and_focus_categories_get_more():
    candidates = []
    # Politics/News dwarf the focus categories on views, as in production.
    for category, base_views in [
        ("Politics", 10_000_000),
        ("News", 9_000_000),
        ("Podcast", 100_000),
        ("Technology", 90_000),
        ("Finance", 80_000),
        ("Education", 70_000),
    ]:
        for i in range(5):
            candidates.append(
                _catalog_cand(
                    f"{category}-{i}", f"{category}-ch{i}", category,
                    base_views - i,
                )
            )

    selected = _select(candidates)

    assert len(selected) == 14
    assert Counter(c["channel_category"] for c in selected) == {
        "Podcast": 3,
        "Technology": 3,
        "Finance": 3,
        "Education": 3,
        "Politics": 1,
        "News": 1,
    }
    # Within a category the highest-view videos win.
    politics = [c for c in selected if c["channel_category"] == "Politics"]
    assert [c["video_id"] for c in politics] == ["Politics-0"]


def test_catalog_quality_channel_may_contribute_three_others_one():
    quality = frozenset({"quality-ch"})
    candidates = [
        _catalog_cand("q1", "quality-ch", "Podcast", 300),
        _catalog_cand("q2", "quality-ch", "Podcast", 290),
        _catalog_cand("q3", "quality-ch", "Podcast", 280),
        _catalog_cand("q4", "quality-ch", "Podcast", 270),
        _catalog_cand("a1", "regular-ch", "Podcast", 260),
        _catalog_cand("a2", "regular-ch", "Podcast", 250),
        _catalog_cand("b1", "other-ch", "Podcast", 240),
    ]

    selected = _select(candidates, limit=10, quality_channel_ids=quality)

    # Podcast quota is 3; backfill then lets the quality channel reach its
    # cap of 3 (never 4) while regular channels stay at 1 each.
    assert [c["video_id"] for c in selected] == ["q1", "q2", "q3", "a1", "b1"]


def test_catalog_rotation_prefers_channel_not_recently_published():
    candidates = [
        _catalog_cand(
            "recent-hit", "recent-ch", "Technology", 1_000_000,
            last_catalog=_CATALOG_NOW - timedelta(days=1),
        ),
        _catalog_cand("fresh", "fresh-ch", "Technology", 100),
        _catalog_cand(
            "stale", "stale-ch", "Technology", 200,
            last_catalog=_CATALOG_NOW - timedelta(days=30),
        ),
    ]

    selected = _select(candidates, limit=2)

    # The million-view channel published yesterday yields to both channels
    # outside the cooldown; among those, views decide.
    assert [c["video_id"] for c in selected] == ["stale", "fresh"]


def test_catalog_total_cap_and_reduced_limit_keeps_minimums_first():
    candidates = [
        _catalog_cand(f"{cat}-{i}", f"{cat}-ch{i}", cat, 1000 - i)
        for cat in enqueue_jobs.CATALOG_CATEGORY_QUOTAS
        for i in range(4)
    ]

    assert len(_select(candidates, limit=5)) == 5
    # Six slots cover exactly one per category before any extras.
    six = _select(candidates, limit=6)
    assert Counter(c["channel_category"] for c in six) == {
        cat: 1 for cat in enqueue_jobs.CATALOG_CATEGORY_QUOTAS
    }
    # Extra slots go to focus categories round-robin, not Politics/News.
    nine = _select(candidates, limit=9)
    counts = Counter(c["channel_category"] for c in nine)
    assert counts["Politics"] == counts["News"] == 1
    assert counts["Podcast"] == counts["Technology"] == 2
    assert _select(candidates, limit=0) == []


def test_catalog_unused_category_slots_backfill_to_focus_categories():
    candidates = [
        _catalog_cand(f"pod-{i}", f"pod-ch{i}", "Podcast", 1000 - i)
        for i in range(6)
    ] + [
        _catalog_cand("pol-0", "pol-ch0", "Politics", 5000),
        _catalog_cand("pol-1", "pol-ch1", "Politics", 4900),
    ]

    selected = _select(candidates, limit=6)

    # Technology/Finance/Education/News have no candidates, so their slots
    # backfill: Podcast exceeds its quota of 3 before Politics gets a 2nd.
    counts = Counter(c["channel_category"] for c in selected)
    assert counts == {"Podcast": 5, "Politics": 1}


def test_catalog_unknown_category_only_fills_leftover_slots():
    candidates = [
        _catalog_cand("gen-0", "gen-ch", "General", 10_000_000),
        _catalog_cand("fin-0", "fin-ch", "Finance", 10),
    ]

    assert [c["video_id"] for c in _select(candidates, limit=1)] == ["fin-0"]
    assert [c["video_id"] for c in _select(candidates, limit=2)] == [
        "fin-0",
        "gen-0",
    ]
