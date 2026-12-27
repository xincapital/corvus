"""Unified `ai_tasks` PostgreSQL outbox helpers (zero LLM calls).

Enqueues work for BriefVid's remote AI agent according to the
Database-as-Contract specification in `tube-summary/docs/ai-agent-contract.md`.
"""
from datetime import datetime, timedelta, timezone
import json

BLOG_LOCALES: list[str] = [
    "en", "zh", "zh-TW", "es", "fr", "de", "ja", "ko", "pt", "ar", "hi",
]


def compute_week_start(now: datetime | None = None) -> datetime:
    """Return Monday 00:00 UTC of the current week."""
    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    days_since_monday = current.weekday()
    return current.replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(
        days=days_since_monday
    )


def enqueue_ai_tasks(conn, tasks: list[dict]) -> int:
    """Idempotently insert tasks into `ai_tasks` (ON CONFLICT DO NOTHING).

    Returns count of newly inserted rows.
    """
    if not tasks:
        return 0

    inserted = 0
    with conn.cursor() as cur:
        for task in tasks:
            payload = task.get("payload")
            payload_json = (
                json.dumps(payload, ensure_ascii=False)
                if payload is not None
                else None
            )
            cur.execute(
                """
                INSERT INTO ai_tasks (
                    task_type,
                    source_key,
                    source_language,
                    target_language,
                    target_slug,
                    blog_group_key,
                    translate_title,
                    payload
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                ON CONFLICT (task_type, source_key, target_language) DO NOTHING
                """,
                (
                    task["task_type"],
                    task["source_key"],
                    task.get("source_language"),
                    task["target_language"],
                    task.get("target_slug"),
                    task.get("blog_group_key"),
                    bool(task.get("translate_title", False)),
                    payload_json,
                ),
            )
            if cur.rowcount and cur.rowcount > 0:
                inserted += cur.rowcount
    conn.commit()
    return inserted
