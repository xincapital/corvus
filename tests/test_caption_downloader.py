"""
Tests for caption_downloader.py.

Covers:
1. Members-only detection and propagation (INGEST-05)
2. Direct Supadata REST API client handling unknown fields ('source', 'upgradeUrl')
3. Supadata multi-key failover on HTTP 402/429 and limit-exceeded errors
4. Supadata async job polling with extra fields
5. NoteGPT dialog/overlay dismissal helper
"""

import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))
from caption_downloader import (
    MembersOnlyError,
    is_members_only_error,
)


class TestIsMembersOnlyError:
    """Pure function — no mocking needed."""

    @pytest.mark.parametrize("message", [
        "members-only",
        "Members-Only",
        "MEMBERS-ONLY",
        "members only",
        "join this channel",
        "available to members",
        "membership required",
        "channel membership",
        "private video",
        "this video is private",
        "video unavailable",
        "this video is unavailable",
        "video is unavailable",
        "video is private",
        "sign in if you have been granted access",
        "Error: content available to members only",
        "SupadataError: join this channel to watch",
    ])
    def test_returns_true_for_members_only_indicators(self, message):
        assert is_members_only_error(message) is True

    @pytest.mark.parametrize("message", [
        "video not found",
        "transcript unavailable",
        "network timeout",
        "rate limit exceeded",
        "invalid video id",
        "",
        "400 Bad Request",
    ])
    def test_returns_false_for_non_members_errors(self, message):
        assert is_members_only_error(message) is False

    def test_accepts_non_string_input(self):
        """Callers pass exception objects; __str__ coercion must work."""
        exc = ValueError("members-only content")
        assert is_members_only_error(exc) is True


def _mock_httpx_response(status_code: int, json_body: dict):
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = json_body
    resp.text = str(json_body)
    return resp


class TestDownloadCaptionsWithSupadataMembersOnly:
    """Verifies the Supadata REST path raises MembersOnlyError when appropriate."""

    def test_raises_members_only_error_on_supadata_members_only(self, tmp_path):
        resp = _mock_httpx_response(403, {
            "error": "video-unavailable",
            "message": "Transcript unavailable: members-only content",
            "details": "Join this channel",
            "upgradeUrl": "https://supadata.ai/pricing",
        })

        with (
            patch("caption_downloader.config.SUPADATA_KEYS", ["fake-key"]),
            patch("caption_downloader.httpx.get", return_value=resp),
        ):
            from caption_downloader import download_captions_with_supadata
            with pytest.raises(MembersOnlyError):
                download_captions_with_supadata(
                    "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
                    tmp_path,
                )

    def test_does_not_raise_members_only_error_for_generic_supadata_failure(self, tmp_path):
        resp = _mock_httpx_response(429, {
            "error": "limit-exceeded",
            "message": "Limit Exceeded",
            "details": "Plan usage limit reached",
            "upgradeUrl": "https://supadata.ai/pricing",
        })

        with (
            patch("caption_downloader.config.SUPADATA_KEYS", ["fake-key"]),
            patch("caption_downloader.httpx.get", return_value=resp),
        ):
            from caption_downloader import download_captions_with_supadata
            with pytest.raises(Exception) as exc_info:
                download_captions_with_supadata(
                    "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
                    tmp_path,
                )
            assert not isinstance(exc_info.value, MembersOnlyError)
            assert "limit-exceeded" in str(exc_info.value)


class TestDownloadCaptionsPropagatesMembersOnly:
    """Verifies download_captions() propagates MembersOnlyError without swallowing it."""

    def test_propagates_members_only_from_supadata(self, tmp_path):
        resp = _mock_httpx_response(403, {
            "error": "transcript-unavailable",
            "message": "members-only video",
            "details": "membership required",
            "upgradeUrl": "https://supadata.ai/pricing",
        })

        with (
            patch("caption_downloader.PLAYWRIGHT_AVAILABLE", False),
            patch("caption_downloader.config.SUPADATA_KEYS", ["fake-key"]),
            patch("caption_downloader.httpx.get", return_value=resp),
        ):
            from caption_downloader import download_captions
            with pytest.raises(MembersOnlyError):
                download_captions(
                    "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
                    tmp_path,
                )

    def test_propagates_members_only_from_notegpt(self, tmp_path):
        with (
            patch("caption_downloader.PLAYWRIGHT_AVAILABLE", True),
            patch(
                "caption_downloader._download_with_notegpt_retries",
                side_effect=MembersOnlyError("join this channel"),
            ),
        ):
            from caption_downloader import download_captions
            with pytest.raises(MembersOnlyError):
                download_captions(
                    "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
                    tmp_path,
                )


class TestDownloadCaptionsWithSupadataSchemaAndFailover:
    def test_ignores_unknown_source_field_on_success(self, tmp_path):
        from caption_downloader import download_captions_with_supadata

        resp = _mock_httpx_response(200, {
            "lang": "en",
            "availableLangs": ["en"],
            "source": "native",  # extra field that broke supadata==1.6.0
            "content": [{"text": "hello world", "offset": 0, "duration": 1500, "lang": "en"}],
        })

        with (
            patch("caption_downloader.config.SUPADATA_KEYS", ["key1"]),
            patch("caption_downloader.httpx.get", return_value=resp),
        ):
            result = download_captions_with_supadata(
                "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
                tmp_path,
            )
            assert result["video_id"] == "dQw4w9WgXcQ"
            assert Path(result["caption_file"]).exists()
            assert "hello world" in Path(result["caption_file"]).read_text(encoding="utf-8")

    def test_handles_async_job_with_extra_source_field(self, tmp_path):
        from caption_downloader import download_captions_with_supadata

        start_resp = _mock_httpx_response(202, {"jobId": "job-12345678"})
        poll_resp = _mock_httpx_response(200, {
            "status": "completed",
            "lang": "en",
            "availableLangs": ["en"],
            "source": "generated",
            "content": [{"text": "async line", "offset": 1000, "duration": 2000}],
        })

        with (
            patch("caption_downloader.config.SUPADATA_KEYS", ["key1"]),
            patch("caption_downloader.httpx.get", side_effect=[start_resp, poll_resp]),
            patch("caption_downloader.time.sleep", lambda _: None),
        ):
            result = download_captions_with_supadata(
                "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
                tmp_path,
            )
            assert "async line" in Path(result["caption_file"]).read_text(encoding="utf-8")

    def test_fails_over_to_next_key_on_limit_exceeded_with_upgrade_url(self, tmp_path):
        from caption_downloader import download_captions_with_supadata

        err_resp = _mock_httpx_response(429, {
            "error": "limit-exceeded",
            "message": "Limit Exceeded",
            "details": "You reached your plan usage limit.",
            "upgradeUrl": "https://supadata.ai/dashboard/billing",  # broke supadata==1.6.0
        })
        ok_resp = _mock_httpx_response(200, {
            "lang": "en",
            "source": "native",
            "content": [{"text": "hi from key2", "offset": 0, "duration": 1000, "lang": "en"}],
        })

        seen_keys = []

        def fake_get(url, headers=None, params=None, timeout=None):
            seen_keys.append(headers["x-api-key"])
            return err_resp if headers["x-api-key"] == "key1" else ok_resp

        with (
            patch("caption_downloader.config.SUPADATA_KEYS", ["key1", "key2"]),
            patch("caption_downloader.httpx.get", side_effect=fake_get),
            patch("caption_downloader.random.shuffle", lambda lst: lst.sort()),
        ):
            result = download_captions_with_supadata(
                "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
                tmp_path,
            )
            assert result["video_id"] == "dQw4w9WgXcQ"
            assert seen_keys == ["key1", "key2"]

    def test_raises_when_all_keys_exceeded(self, tmp_path):
        from caption_downloader import download_captions_with_supadata

        err_resp = _mock_httpx_response(429, {
            "error": "limit-exceeded",
            "message": "Limit Exceeded",
            "details": "Monthly quota reached",
            "upgradeUrl": "https://supadata.ai/dashboard/billing",
        })

        with (
            patch("caption_downloader.config.SUPADATA_KEYS", ["key1", "key2"]),
            patch("caption_downloader.httpx.get", return_value=err_resp) as mock_get,
        ):
            with pytest.raises(Exception) as exc_info:
                download_captions_with_supadata(
                    "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
                    tmp_path,
                )
            assert mock_get.call_count == 2
            assert "limit-exceeded" in str(exc_info.value)

    def test_treats_206_partial_content_as_error(self, tmp_path):
        from caption_downloader import download_captions_with_supadata

        resp = _mock_httpx_response(206, {
            "error": "transcript-unavailable",
            "message": "No transcript",
            "details": "Video has no captions",
            "upgradeUrl": "https://supadata.ai/pricing",
        })

        with (
            patch("caption_downloader.config.SUPADATA_KEYS", ["key1"]),
            patch("caption_downloader.httpx.get", return_value=resp),
        ):
            with pytest.raises(Exception) as exc_info:
                download_captions_with_supadata(
                    "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
                    tmp_path,
                )
            assert "transcript-unavailable" in str(exc_info.value)


class TestNoteGptDialogDismissal:
    def test_dismisses_open_dialog_via_close_button(self):
        from caption_downloader import _dismiss_notegpt_dialogs

        page = MagicMock()
        close_btn = MagicMock()
        close_btn.is_visible.return_value = True
        page.query_selector_all.return_value = [close_btn]
        # After clicking Close, no open dialog/overlay remains
        page.evaluate.return_value = 0

        _dismiss_notegpt_dialogs(page)

        close_btn.click.assert_called_once()
        page.keyboard.press.assert_not_called()

    def test_falls_back_to_escape_when_close_button_not_found(self):
        from caption_downloader import _dismiss_notegpt_dialogs

        page = MagicMock()
        page.query_selector_all.return_value = []
        # First check sees 2 open elements; after Escape sees 0
        page.evaluate.side_effect = [2, 0]

        _dismiss_notegpt_dialogs(page)

        page.keyboard.press.assert_called_once_with("Escape")

    def test_no_action_when_no_dialog_open(self):
        from caption_downloader import _dismiss_notegpt_dialogs

        page = MagicMock()
        page.query_selector_all.return_value = []
        page.evaluate.return_value = 0

        _dismiss_notegpt_dialogs(page)

        page.keyboard.press.assert_not_called()

