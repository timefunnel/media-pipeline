import json
import os
import socket
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock
import urllib.error
import urllib.request
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "app"))

for category in ("movie", "tv", "anime", "adult", "other"):
    prefix = "MEDIA_PIPELINE_%s" % category.upper()
    os.environ.setdefault(prefix + "_MSG_LIBRARY_ID", "test-%s-library" % category)
    os.environ.setdefault(prefix + "_MSG_ROOT_ID", "test-%s-root" % category)

from pipeline.bot import BotConfig, PipelineBotService
from pipeline.bot import (
    classify_115_resource_entries,
    parse_multi_video_episode,
    parse_follow_episode,
    wait_openlist_directory,
    wait_openlist_offline_result_names,
    wait_openlist_receive_entry_count,
    wait_openlist_receive_move,
    wait_openlist_receive_root_entries,
)
from pipeline.config import category_to_folder_id, category_to_msg_library_root, category_to_openlist_path
from pipeline.internal_api import (
    ApiError,
    ImportTaskManager,
    InternalApiApplication,
    InternalApiServer,
    InternalApiStore,
    subscription_source_block_key,
    upgrade_target_scrape_queries,
)
from pipeline.mediastation import MediaStationApiError, MediaStationClient


TARGET = {
    "library_id": "library-current",
    "root_id": "root-current",
    "root_openlist_path": category_to_openlist_path("movie"),
    "provider": "tmdb-current",
    "media_type": "movie-current",
}


def target_for(category, **updates):
    target = {**TARGET, "root_openlist_path": category_to_openlist_path(category)}
    target.update(updates)
    return target


class OpenListReceiveMoveWaitTest(unittest.TestCase):
    def test_retries_only_the_receive_pending_error_until_move_succeeds(self):
        class FakeOpenList:
            def __init__(self):
                self.calls = 0

            def move_names(self, src_dir, dst_dir, names):
                self.calls += 1
                if self.calls == 1:
                    raise RuntimeError("OpenList move failed: code: 990007, message: receive still running")

        client = FakeOpenList()
        wait_openlist_receive_move(
            client,
            "/115/temp",
            "/115/temp/staging",
            ["received-folder"],
            timeout_seconds=1,
            poll_seconds=0,
            wait_fn=lambda _seconds: None,
        )
        self.assertEqual(client.calls, 2)

    def test_does_not_retry_other_move_failures(self):
        class FakeOpenList:
            def __init__(self):
                self.calls = 0

            def move_names(self, src_dir, dst_dir, names):
                self.calls += 1
                raise RuntimeError("OpenList move failed: permission denied")

        client = FakeOpenList()
        with self.assertRaisesRegex(RuntimeError, "permission denied"):
            wait_openlist_receive_move(client, "/115/temp", "/115/temp/staging", ["received-folder"])
        self.assertEqual(client.calls, 1)

    def test_waits_until_upgrade_directory_is_visible(self):
        class FakeOpenList:
            def __init__(self):
                self.calls = 0

            def list_path(self, path, refresh=False):
                self.calls += 1
                if self.calls == 1:
                    raise RuntimeError("OpenList list failed: object not found")
                return {"code": 200, "data": {"content": []}}

        client = FakeOpenList()
        result = wait_openlist_directory(
            client,
            "/115/anime",
            "Show [upgrade-task]",
            timeout_seconds=1,
            poll_seconds=0,
            wait_fn=lambda _seconds: None,
        )

        self.assertEqual(result["name"], "Show [upgrade-task]")
        self.assertEqual(client.calls, 2)

    def test_retries_receive_root_read_timeout_until_listing_succeeds(self):
        class FakeOpenList:
            def __init__(self):
                self.calls = 0

            def list_all(self, path, refresh=False):
                self.calls += 1
                if path != "/115/temp":
                    raise AssertionError("unexpected receive root path")
                if not refresh:
                    raise AssertionError("receive root listing must refresh")
                if self.calls == 1:
                    raise RuntimeError("OpenList request failed: The read operation timed out")
                return [{"name": "received-folder"}]

        client = FakeOpenList()
        entries = wait_openlist_receive_root_entries(
            client,
            "/115/temp",
            timeout_seconds=1,
            poll_seconds=0,
            wait_fn=lambda _seconds: None,
        )
        self.assertEqual(entries, [{"name": "received-folder"}])
        self.assertEqual(client.calls, 2)

    def test_does_not_retry_other_receive_root_listing_failures(self):
        class FakeOpenList:
            def __init__(self):
                self.calls = 0

            def list_all(self, _path, refresh=False):
                self.calls += 1
                raise RuntimeError("OpenList list failed: permission denied")

        client = FakeOpenList()
        with self.assertRaisesRegex(RuntimeError, "permission denied"):
            wait_openlist_receive_root_entries(client, "/115/temp")
        self.assertEqual(client.calls, 1)

    def test_waits_for_direct_receive_entry_count_without_matching_names(self):
        class FakeOpenList:
            def __init__(self):
                self.calls = 0

            def list_all(self, path, refresh=False):
                self.calls += 1
                self.assert_request = (path, refresh)
                if self.calls == 1:
                    return [{"name": "01.mkv"}]
                return [{"name": "01.mkv"}, {"name": "02.mkv"}]

        client = FakeOpenList()
        entries = wait_openlist_receive_entry_count(
            client,
            "/115/临时/追更任务/series/task",
            2,
            timeout_seconds=1,
            poll_seconds=0,
            wait_fn=lambda _seconds: None,
        )

        self.assertEqual(len(entries), 2)
        self.assertEqual(client.calls, 2)
        self.assertEqual(client.assert_request, ("/115/临时/追更任务/series/task", True))

    def test_direct_receive_entry_count_rejects_unexpected_extra_items(self):
        class FakeOpenList:
            def list_all(self, _path, refresh=False):
                return [{"name": "01.mkv"}, {"name": "02.mkv"}]

        with self.assertRaisesRegex(RuntimeError, "exceeds 115 result: expected=1 actual=2"):
            wait_openlist_receive_entry_count(FakeOpenList(), "/115/temp/task", 1, timeout_seconds=0)

    def test_offline_result_wait_matches_the_completed_task_name(self):
        class FakeOpenList:
            def __init__(self):
                self.calls = 0

            def list_all(self, path, refresh=False):
                self.calls += 1
                self.assert_request = (path, refresh)
                if self.calls == 1:
                    return [{"name": "追更任务", "is_dir": True}]
                return [
                    {"name": "追更任务", "is_dir": True},
                    {"name": "凡人修仙传.115-120", "is_dir": True},
                ]

        client = FakeOpenList()
        names = wait_openlist_offline_result_names(
            client,
            "/115/临时",
            "凡人修仙传.115-120",
            timeout_seconds=1,
            poll_seconds=0,
            wait_fn=lambda _seconds: None,
        )

        self.assertEqual(names, ["凡人修仙传.115-120"])
        self.assertEqual(client.assert_request, ("/115/临时", True))
        self.assertEqual(client.calls, 2)

    def test_offline_result_wait_rejects_a_different_result_name(self):
        class FakeOpenList:
            def list_all(self, _path, refresh=False):
                return [{"name": "另一部动画", "is_dir": True}]

        with self.assertRaisesRegex(RuntimeError, "does not match task"):
            wait_openlist_offline_result_names(
                FakeOpenList(), "/115/临时", "凡人修仙传", timeout_seconds=0
            )

    def test_offline_result_wait_rejects_multiple_unclaimed_entries(self):
        class FakeOpenList:
            def list_all(self, _path, refresh=False):
                return [
                    {"name": "凡人修仙传", "is_dir": True},
                    {"name": "未知目录", "is_dir": True},
                ]

        with self.assertRaisesRegex(RuntimeError, "multiple offline results"):
            wait_openlist_offline_result_names(
                FakeOpenList(), "/115/临时", "凡人修仙传", timeout_seconds=0
            )

    def test_offline_result_wait_times_out_without_an_unclaimed_entry(self):
        class FakeOpenList:
            def list_all(self, _path, refresh=False):
                return [{"name": "追更任务", "is_dir": True}]

        with self.assertRaisesRegex(RuntimeError, "did not appear"):
            wait_openlist_offline_result_names(
                FakeOpenList(), "/115/临时", "凡人修仙传", timeout_seconds=0
            )

    def test_offline_result_wait_honors_stop_check_before_listing(self):
        class FakeOpenList:
            def list_all(self, _path, refresh=False):
                raise AssertionError("listing should not run after cancellation")

        with self.assertRaisesRegex(RuntimeError, "canceled"):
            wait_openlist_offline_result_names(
                FakeOpenList(),
                "/115/临时",
                "凡人修仙传",
                stop_check=lambda: (_ for _ in ()).throw(RuntimeError("canceled")),
            )

    def test_direct_receive_count_honors_stop_check_before_listing(self):
        class FakeOpenList:
            def list_all(self, _path, refresh=False):
                raise AssertionError("listing should not run after cancellation")

        with self.assertRaisesRegex(RuntimeError, "canceled"):
            wait_openlist_receive_entry_count(
                FakeOpenList(),
                "/115/临时/追更任务/series/task",
                1,
                stop_check=lambda: (_ for _ in ()).throw(RuntimeError("canceled")),
            )


class ResultList(list):
    def __init__(self, items, metadata=None):
        super().__init__(items)
        self.metadata = dict(metadata or {})


class FakePipelineService:
    def __init__(
        self,
        warning=False,
        missing_media_id=False,
        sync_error="",
        sync_delay=0,
        download_delay=0,
        duplicate=None,
        upgrade_target_error=None,
        upgrade_remove_error=None,
        upgrade_duplicate_match=False,
        upgrade_duplicate_match_error=None,
        defer_enhancements=False,
        post_enhancement_error="",
    ):
        self.warning = warning
        self.missing_media_id = missing_media_id
        self.sync_error = sync_error
        self.sync_delay = sync_delay
        self.download_delay = download_delay
        self.duplicate = duplicate
        self.upgrade_target_error = upgrade_target_error
        self.upgrade_remove_error = upgrade_remove_error
        self.upgrade_duplicate_match = upgrade_duplicate_match
        self.upgrade_duplicate_match_error = upgrade_duplicate_match_error
        self.defer_enhancements = bool(defer_enhancements)
        self.post_enhancement_error = post_enhancement_error
        self.submit_uris = []
        self.task_status_calls = []
        self.sync_targets = []
        self.sync_titles = []
        self.sync_scrape_queries = []
        self.sync_upgrade_media_ids = []
        self.sync_input_tasks = []
        self.sync_results = []
        self.post_enhancement_calls = []
        self.cancel_calls = []
        self.duplicate_calls = []
        self.upgrade_target_calls = []
        self.upgrade_duplicate_match_calls = []
        self.upgrade_remove_calls = []
        self.upgrade_prepare_calls = []
        self.import_prepare_calls = []
        self.submit_error = None
        self.submit_target_folder_ids = []
        self._sequence = 0
        self._lock = threading.Lock()
        self.active = 0
        self.max_active = 0
        self.active_by_owner_target = {}
        self.max_by_target = {}
        self.active_by_owner = {}
        self.max_by_owner = {}
        self.download_active = 0
        self.max_download_active = 0
        self.subtitle_preview_calls = []
        self.subtitle_apply_calls = []
        self.subtitle_season_search_calls = []
        self.subscription_staging = None
        self.subscription_stagings = {}
        self.subscription_entries = []
        self.subscription_prepare_calls = []
        self.subscription_validate_root_calls = []
        self.subscription_claim_calls = []
        self.subscription_inspect_hints = []
        self.subscription_cleanup_calls = []
        self.subscription_settle_calls = []
        self.subscription_cleanup_error = None
        self.subscription_verify_result = None
        self.subscription_receive_active = 0
        self.subscription_receive_max_active = 0
        self.reset_resubmit_calls = []
        self.migration_validate_calls = []
        self.migration_apply_calls = []
    def search(self, query, category, limit=20):
        return ResultList(
            [{"title": query, "download_uri": "magnet:?xt=urn:btih:%s" % query.upper(), "rank": 1}],
            metadata={"profile": category},
        )

    def search_subscription_follow(self, query, category, limit=20):
        return self.search(query, category, limit=limit)

    def search_capabilities(self):
        return {"pansou": True, "bt4g": True, "llm_rerank": False}

    def search_pansou(self, query, limit=20):
        return [{"title": query, "download_uri": "https://115.com/s/%s" % query, "rank": 1}]

    def search_bt4g(self, query, category="movie", limit=20):
        return ResultList(
            [{"title": query, "download_uri": "magnet:?xt=urn:btih:BT4G%s" % query.upper(), "rank": 1}],
            metadata={"profile": "bt4g", "category": category},
        )

    def validate_media_candidate_migration(self, candidate, target_category):
        self.migration_validate_calls.append((dict(candidate), target_category))
        return {
            "source_openlist_path": candidate["source_openlist_path"],
            "target_openlist_path": "/115/动漫/作品",
            "target_category": target_category,
            "media_count": 2,
            "series_count": 1,
        }

    def migrate_media_candidate(self, candidate, target_category):
        self.migration_apply_calls.append((dict(candidate), target_category))
        return {
            "source_openlist_path": candidate["source_openlist_path"],
            "target_openlist_path": "/115/动漫/作品",
            "target_category": target_category,
            "media_count": 2,
            "series_count": 1,
            "openlist_moved": True,
        }


    def subtitle_search_candidates(self, media_id, limit=20):
        return {
            "media_id": media_id,
            "title": "MIDE-605",
            "category": "adult",
            "code": "MIDE-605",
            "query": "MIDE-605",
            "candidates": [
                {
                    "media_id": media_id,
                    "title": "MIDE-605",
                    "subtitle_title": "MIDE-605 简体中文",
                    "provider": "subtitlecat",
                    "provider_id": "https://subtitle.invalid/private-result",
                    "filename": "MIDE-605.zh-CN.srt",
                    "language": "zh-CN",
                    "source_score": 120,
                    "rank": 1,
                    "query": "MIDE-605",
                    "code": "MIDE-605",
                    "candidate": {"url": "https://subtitle.invalid/private-result"},
                }
            ][:limit],
        }

    def preview_subtitle_candidate(self, candidate, max_chars=8000):
        self.subtitle_preview_calls.append((dict(candidate), max_chars))
        return {
            **candidate,
            "content_sample": "第一行字幕\n第二行字幕",
            "preview_char_count": 11,
            "preview_line_count": 2,
        }

    def apply_subtitle_candidate(self, candidate):
        self.subtitle_apply_calls.append(dict(candidate))
        return {
            "subtitle_match_status": "success",
            "subtitle_match_source": candidate.get("provider"),
            "subtitle_match_filename": candidate.get("filename"),
            "subtitle_match_count": 1,
        }

    def submit(
        self,
        category,
        download_uri,
        target_folder_id=None,
    ):
        if self.submit_error is not None:
            raise self.submit_error
        with self._lock:
            self._sequence += 1
            info_hash = "HASH%03d" % self._sequence
            self.submit_uris.append(download_uri)
            self.last_submit_target_folder_id = target_folder_id
            self.submit_target_folder_ids.append(target_folder_id)
        status_name = "submitted" if self.download_delay else "success"
        task = {
            "info_hash": info_hash,
            "name": "120集全",
            "status_name": status_name,
            "percent_done": 0 if self.download_delay else 100,
        }
        return {
            "state": True,
            "submit_kind": "115_offline",
            "tasks": [task],
            "task_status": task,
            "raw": {"data": {"items": [{"name": "120集全"}]}},
        }

    def subtitle_search_season_candidates(self, media_id, season, title="", targets=None, limit=20):
        self.subtitle_season_search_calls.append((media_id, season, title, list(targets or []), limit))
        candidates = []
        for target in targets or []:
            candidates.append(
                {
                    "media_id": target["media_id"],
                    "season": season,
                    "episode_key": target["episode_key"],
                    "title": target["episode_key"] + ".CHS-ENG",
                    "provider": "subhd",
                    "provider_id": target["media_id"] + "-candidate",
                    "filename": target["episode_key"] + ".ass",
                    "language": "双语 简体 英语",
                    "language_tags": ["双语", "简体", "英语"],
                    "formats": ["ASS"],
                    "subtitle_group": "测试字幕组",
                    "source_type": "原创翻译",
                    "like_count": 11,
                    "download_count": 11883,
                    "uploader": "Teclast",
                    "uploaded_at": "2022-07-11T08:30:00+08:00",
                    "uploaded_date": "2022-07-11",
                    "url": "https://subhd.tv/a/" + target["media_id"],
                    "source_score": 12083,
                    "rank": 1,
                    "query": target["episode_key"],
                    "code": "",
                    "candidate": {"id": target["media_id"] + "-candidate", "language": "简体"},
                }
            )
        return {
            "media_id": media_id,
            "title": title,
            "category": "tv",
            "season": season,
            "query": title + " S%02d" % season,
            "detail_url": "https://subhd.tv/d/35069688",
            "detail_title": "测试剧 第一季",
            "candidates": candidates[:limit],
        }

    def prepare_import_target(self, category, import_id, title, purpose="import"):
        self.import_prepare_calls.append((category, import_id, title, purpose))
        if purpose == "upgrade":
            self.upgrade_prepare_calls.append((category, import_id, title))
        prefix = "Upgrade" if purpose == "upgrade" else "Import"
        return {
            "folder_id": purpose + "-folder-" + import_id,
            "openlist_path": category_to_openlist_path(category).rstrip("/") + "/" + prefix + "-" + import_id,
            "folder_name": prefix + "-" + import_id,
            "purpose": purpose,
        }

    def prepare_subscription_staging(self, category, import_id, work_key):
        self.subscription_prepare_calls.append((category, import_id, work_key))
        if import_id not in self.subscription_stagings:
            self.subscription_stagings[import_id] = {
                "receive_root_folder_id": "temporary-root-cid",
                "receive_root_path": "/115/临时",
                "openlist_path": "/115/临时/追更任务/%s/%s" % (work_key, import_id),
            }
        self.subscription_staging = self.subscription_stagings[import_id]
        return dict(self.subscription_staging)

    def validate_subscription_receive_root(self, staging):
        self.subscription_validate_root_calls.append(dict(staging))
        self.subscription_receive_active += 1
        self.subscription_receive_max_active = max(
            self.subscription_receive_max_active,
            self.subscription_receive_active,
        )
        time.sleep(0.03)
        self.subscription_receive_active -= 1
        return {"receive_root_path": staging["receive_root_path"], "entries": ["追更任务"]}

    def claim_subscription_transfer(
        self, staging, submit_result, completed_task=None, stop_check=None
    ):
        if stop_check is not None:
            stop_check()
        self.subscription_claim_calls.append(
            (dict(staging), dict(submit_result), dict(completed_task or {}))
        )
        claimed = dict(staging)
        claimed.update({"received_names": ["120集全"], "claimed_at": int(time.time())})
        self.subscription_staging = dict(claimed)
        for import_id, candidate in self.subscription_stagings.items():
            if candidate.get("openlist_path") == staging.get("openlist_path"):
                self.subscription_stagings[import_id] = dict(claimed)
                break
        return claimed

    def inspect_subscription_staging(self, category, staging, season, episode_hints=None):
        self.subscription_inspect_hints.append(sorted(episode_hints or []))
        entries = [dict(item) for item in self.subscription_entries] if staging.get("claimed_at") else []
        by_episode = {}
        unknown = []
        for item in entries:
            if item.get("kind") != "video":
                continue
            episode = item.get("episode")
            if not episode:
                unknown.append(item.get("fn"))
                continue
            by_episode.setdefault(int(episode), []).append(item.get("fn"))
        return {
            "entries": entries,
            "videos": [],
            "verified_episodes": sorted(by_episode),
            "unknown_videos": unknown,
            "duplicate_episodes": {str(key): value for key, value in by_episode.items() if len(value) > 1},
        }

    def inspect_subscription_submit_result(
        self,
        category,
        submit_result,
        completed_task,
        season,
        episode_hints=None,
    ):
        by_episode = {}
        unknown = []
        for item in self.subscription_entries:
            if item.get("kind") != "video":
                continue
            episode = item.get("episode")
            if not episode:
                unknown.append(item.get("fn"))
                continue
            by_episode.setdefault(int(episode), []).append(item.get("fn"))
        return {
            "source_kind": (submit_result or {}).get("submit_kind") or "115_offline",
            "inspection_timing": "before_transfer"
            if (submit_result or {}).get("submit_kind") == "115_share_receive"
            else "after_download",
            "top_level_item_count": 1,
            "request_count": 1,
            "entry_count": len(self.subscription_entries),
            "verified_episodes": sorted(by_episode),
            "unknown_videos": sorted(unknown),
            "duplicate_episodes": {
                str(key): value for key, value in by_episode.items() if len(value) > 1
            },
        }

    def plan_subscription_promotion(self, staging, selected_episodes, season):
        selected = set(selected_episodes)
        files = [
            {
                "path": item.get("path") or "/115/anime/temp/test/" + item["fn"],
                "name": item["fn"],
                "episode": item.get("episode"),
                "kind": item.get("kind"),
            }
            for item in staging.get("entries") or []
            if item.get("episode") in selected or item.get("sidecar_episode") in selected
        ]
        return {"files": files, "episodes": sorted(selected)}

    def promote_subscription_episodes(self, category, staging, target_openlist_path, selected_episodes, season, plan=None):
        return {
            "target_openlist_path": target_openlist_path,
            "moved_paths": [item["path"] for item in (plan or {}).get("files") or []],
            "moved_names": [item["name"] for item in (plan or {}).get("files") or []],
            "reused_names": [],
            "moved_episodes": sorted(selected_episodes),
        }

    def refresh_subscription_target(self, target_openlist_path):
        return {"path": target_openlist_path}

    def verify_subscription_msg_episodes(self, category, target_openlist_path, season, selected_episodes, target=None, media_items=None):
        if self.subscription_verify_result is not None:
            return dict(self.subscription_verify_result)
        return {"verified_episodes": sorted(selected_episodes), "missing_episodes": [], "duplicate_episodes": {}}

    def refresh_subscription_media_receipt(self, category, target, task, identities):
        out = dict(task)
        if out.get("msg_scan_status") != "success":
            raise AssertionError("post-processing retry discarded the scan receipt")
        return out

    def cleanup_subscription_staging(self, category, staging):
        self.subscription_cleanup_calls.append((category, dict(staging)))
        if self.subscription_cleanup_error is not None:
            raise self.subscription_cleanup_error

    def settle_subscription_staging(self, category, staging, terminal_status, promoted=False):
        self.subscription_settle_calls.append(
            (category, dict(staging), terminal_status, bool(promoted))
        )
        if terminal_status == "failed" and not promoted and self.subscription_entries:
            return {
                "status": "retained",
                "reason": "retryable_content_before_promotion",
                "path": staging["openlist_path"],
                "entry_count": len(self.subscription_entries),
            }
        self.cleanup_subscription_staging(category, staging)
        return {
            "status": "cleaned",
            "reason": "task_canceled"
            if terminal_status == "canceled"
            else (
                "promoted_files_no_longer_need_staging"
                if promoted
                else "empty_failed_staging"
            ),
            "path": staging["openlist_path"],
            "cleaned_at": int(time.time()),
        }

    def check_duplicate(self, category, query, candidate, target=None):
        self.duplicate_calls.append((category, query, dict(candidate), dict(target or {})))
        return dict(self.duplicate) if self.duplicate is not None else None

    def validate_upgrade_target(self, media_id, target):
        self.upgrade_target_calls.append((media_id, dict(target or {})))
        if self.upgrade_target_error:
            raise ValueError(self.upgrade_target_error)
        return {"id": media_id, "library_id": (target or {}).get("library_id"), "title": "Upgrade Target"}

    def upgrade_duplicate_matches_target(self, upgrade_target, duplicate, category):
        self.upgrade_duplicate_match_calls.append((dict(upgrade_target or {}), dict(duplicate or {}), category))
        if self.upgrade_duplicate_match_error:
            raise RuntimeError(self.upgrade_duplicate_match_error)
        return self.upgrade_duplicate_match

    def remove_upgrade_target(
        self,
        old_media_id,
        new_media_id,
        target,
        upgrade_scope="media",
        new_source_paths=None,
        category=None,
    ):
        self.upgrade_remove_calls.append(
            (old_media_id, new_media_id, dict(target or {}), upgrade_scope, list(new_source_paths or []), category)
        )
        if self.upgrade_remove_error:
            raise RuntimeError(self.upgrade_remove_error)
        if upgrade_scope == "work":
            return {"status": "success", "removed": 2, "preserved": 2}
        return {"status": "removed", "media_id": old_media_id}

    def task_status(self, category, info_hash):
        self.task_status_calls.append((category, info_hash))
        with self._lock:
            self.download_active += 1
            self.max_download_active = max(self.max_download_active, self.download_active)
        try:
            if self.download_delay:
                time.sleep(self.download_delay)
        finally:
            with self._lock:
                self.download_active -= 1
        return {
            "info_hash": info_hash,
            "name": "120集全",
            "status_name": "success",
            "percent_done": 100,
        }

    def cancel_task(self, category, info_hash):
        self.cancel_calls.append((category, info_hash))
        return {"info_hash": info_hash, "status_name": "cancelled"}

    def reset_task_for_resubmit(self, category, info_hash):
        self.reset_resubmit_calls.append((category, info_hash))
        return {"deleted": True, "task": {"info_hash": info_hash}, "response": {"state": True}}

    def sync_completed_task(
        self,
        category,
        title,
        task,
        progress_callback=None,
        target=None,
        preferred_scrape_queries=None,
        upgrade_media_id=None,
    ):
        target = dict(target or {})
        self.sync_targets.append(target)
        self.sync_titles.append(title)
        self.sync_scrape_queries.append(list(preferred_scrape_queries or []))
        self.sync_upgrade_media_ids.append(upgrade_media_id)
        self.sync_input_tasks.append(dict(task or {}))
        if progress_callback:
            progress_callback({**task, "msg_sync_status": "running", "msg_scan_status": "running"})
        target_key = (target.get("library_id"), target.get("root_id"))
        owner = str(title).split("|", 1)[0] if "|" in str(title) else "unknown"
        with self._lock:
            self.active += 1
            self.max_active = max(self.max_active, self.active)
            current = self.active_by_owner_target.get(target_key, 0) + 1
            self.active_by_owner_target[target_key] = current
            self.max_by_target[target_key] = max(self.max_by_target.get(target_key, 0), current)
            owner_active = self.active_by_owner.get(owner, 0) + 1
            self.active_by_owner[owner] = owner_active
            self.max_by_owner[owner] = max(self.max_by_owner.get(owner, 0), owner_active)
        try:
            if self.sync_delay:
                time.sleep(self.sync_delay)
        finally:
            with self._lock:
                self.active -= 1
                self.active_by_owner_target[target_key] -= 1
                self.active_by_owner[owner] -= 1
        result = {
            **task,
            "msg_sync_status": "success",
            "msg_scan_status": "success",
            "msg_scrape_status": "success",
            "subtitle_match_status": "success",
            "msg_ingest_scan_added": len(
                {
                    item.get("episode")
                    for item in self.subscription_entries
                    if item.get("kind") == "video" and item.get("episode") and int(item.get("episode")) > 114
                }
            ),
            "msg_ingest_applied_media_identities": list(
                task.get("subscription_target_media_identities") or []
            ),
        }
        if self.defer_enhancements and task.get("defer_enhancements") and not task.get("post_enhancement_execution"):
            result.update(
                {
                    "msg_scrape_status": "deferred",
                    "msg_scrape_reason": "post_ingest_deferred",
                    "subtitle_match_status": "deferred",
                    "subtitle_match_reason": "post_ingest_deferred",
                    "post_enhancement_status": "pending",
                    "post_enhancement_stage": "scrape",
                }
            )
        elif self.defer_enhancements and task.get("post_enhancement_execution"):
            self.post_enhancement_calls.append(dict(task))
            if self.post_enhancement_error:
                result.update(
                    {
                        "msg_sync_status": "failed",
                        "msg_scan_status": "success",
                        "msg_scrape_status": "failed",
                        "msg_scrape_error": self.post_enhancement_error,
                        "post_enhancement_status": "failed",
                        "post_enhancement_stage": "scrape",
                        "post_enhancement_error": self.post_enhancement_error,
                    }
                )
            else:
                result.update(
                    {
                        "msg_scrape_status": "success",
                        "subtitle_match_status": "success",
                        "post_enhancement_status": "success",
                        "post_enhancement_stage": "completed",
                    }
                )
        if self.sync_error:
            result["msg_sync_status"] = "failed"
            result["msg_scan_status"] = "failed"
            result["msg_error"] = self.sync_error
        elif not self.missing_media_id:
            result["msg_media_id"] = "media-" + task["info_hash"]
            result["msg_media_title"] = "MSG " + title
            if category in ("tv", "anime"):
                result["msg_target_scan_status"] = "success"
                result["msg_target_scan_path"] = task.get("import_target_openlist_path") or (
                    target["root_openlist_path"].rstrip("/") + "/Imported-Show"
                )
        if self.warning:
            result["subtitle_match_status"] = "failed"
            result["subtitle_match_error"] = "subtitle provider failed"
        self.sync_results.append(dict(result))
        return result


class InternalApiTestCase(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self.tempdir.name) / "state.db")

    def tearDown(self):
        self.tempdir.cleanup()

    def build_components(
        self,
        service=None,
        workers=3,
        owner_workers=2,
        poll_seconds=0.01,
        offline_wait_slice_seconds=300,
    ):
        service = service or FakePipelineService()
        store = InternalApiStore(self.db_path)
        manager = ImportTaskManager(
            service,
            store,
            workers=workers,
            owner_workers=owner_workers,
            poll_seconds=poll_seconds,
            offline_wait_slice_seconds=offline_wait_slice_seconds,
        )
        application = InternalApiApplication(service, store, manager)
        return service, store, manager, application

    def search_candidate(self, application, owner_id="owner-a", query="sintel", category="movie"):
        response = application.search(
            {"owner_id": owner_id, "query": query, "category": category, "source": "default", "limit": 5}
        )
        return response["session_id"], response["items"][0]["candidate_id"], response

    def import_payload(self, session_id, candidate_id, category="movie", target=None):
        return {
            "owner_id": "owner-a",
            "search_session_id": session_id,
            "candidate_id": candidate_id,
            "category": category,
            **dict(target or TARGET),
        }

    def wait_final(self, manager, owner_id, import_id, timeout=3):
        deadline = time.time() + timeout
        while time.time() < deadline:
            task = manager.get_import(owner_id, import_id)
            if task["status"] in {"completed", "completed_with_warning", "failed", "canceled"}:
                return task
            time.sleep(0.01)
        self.fail("import task did not reach a final state")


class MediaMigrationApiTest(InternalApiTestCase):
    def migration_payload(self):
        return {
            "owner_id": "admin-id",
            "target_category": "anime",
            "candidate": {
                "title": "作品",
                "category": "tv",
                "library_id": "tv-library",
                "library_root_id": "tv-root",
                "source_openlist_path": "/115/剧集/作品",
                "source_kind": "folder",
                "ignored": "must-not-cross-the-boundary",
            },
        }

    def test_validate_and_apply_reuse_pipeline_bot_migration(self):
        service, _store, _manager, application = self.build_components()

        validated = application.validate_media_migration(self.migration_payload())
        applied = application.apply_media_migration(self.migration_payload())

        self.assertEqual(validated["target_openlist_path"], "/115/动漫/作品")
        self.assertTrue(applied["openlist_moved"])
        self.assertEqual(service.migration_validate_calls[0][1], "anime")
        self.assertEqual(service.migration_apply_calls[0][1], "anime")
        self.assertNotIn("ignored", service.migration_apply_calls[0][0])

    def test_rejects_untrusted_migration_shape_before_service_call(self):
        service, _store, _manager, application = self.build_components()
        payload = self.migration_payload()
        payload["candidate"]["source_kind"] = "directory"

        with self.assertRaisesRegex(ApiError, "source_kind"):
            application.apply_media_migration(payload)

        self.assertEqual(service.migration_apply_calls, [])


class BotApiConfigTest(InternalApiTestCase):
    def test_config_requires_token_when_internal_api_is_enabled(self):
        with self.assertRaisesRegex(RuntimeError, "INTERNAL_API_TOKEN missing"):
            BotConfig.from_env(
                {
                    "TG_BOT_TOKEN": "123:token",
                    "TG_ALLOWED_USER_IDS": "1",
                    "INTERNAL_API_ENABLED": "1",
                }
            )

    def test_config_reads_internal_api_worker_limits(self):
        config = BotConfig.from_env(
            {
                "TG_BOT_TOKEN": "123:token",
                "TG_ALLOWED_USER_IDS": "1",
                "INTERNAL_API_ENABLED": "1",
                "INTERNAL_API_TOKEN": "secret",
                "INTERNAL_API_HOST": "0.0.0.0",
                "INTERNAL_API_PORT": "9876",
                "INTERNAL_API_WORKERS": "3",
                "INTERNAL_API_OWNER_WORKERS": "2",
                "INTERNAL_API_OFFLINE_WAIT_SLICE_SECONDS": "120",
                "INTERNAL_API_SEARCH_TTL_SECONDS": "900",
            }
        )
        self.assertTrue(config.internal_api_enabled)
        self.assertEqual(config.internal_api_token, "secret")
        self.assertEqual(config.internal_api_host, "0.0.0.0")
        self.assertEqual(config.internal_api_port, 9876)
        self.assertEqual(config.internal_api_workers, 3)
        self.assertEqual(config.internal_api_owner_workers, 2)
        self.assertEqual(config.internal_api_offline_wait_slice_seconds, 120)
        self.assertEqual(config.internal_api_search_ttl_seconds, 900)


class SubtitleApiTest(InternalApiTestCase):
    def test_search_preview_and_apply_keep_raw_candidate_server_side(self):
        service, _store, manager, application = self.build_components()
        try:
            search = application.search_subtitles({"owner_id": "admin", "media_id": "media-1", "limit": 10})
            self.assertEqual(search["media_id"], "media-1")
            self.assertEqual(search["items"][0]["provider"], "subtitlecat")
            self.assertNotIn("candidate", search["items"][0])
            self.assertNotIn("provider_id", search["items"][0])
            self.assertRegex(search["items"][0]["application_key"], r"^[0-9a-f]{64}$")
            self.assertNotIn("private-result", search["items"][0]["application_key"])

            selection = {
                "owner_id": "admin",
                "media_id": "media-1",
                "search_session_id": search["session_id"],
                "candidate_id": search["items"][0]["candidate_id"],
            }
            preview = application.preview_subtitle(selection)
            self.assertEqual(preview["content_sample"], "第一行字幕\n第二行字幕")
            self.assertEqual(preview["candidate_id"], selection["candidate_id"])
            applied = application.apply_subtitle(selection)
            self.assertEqual(applied["status"], "success")
            self.assertEqual(applied["filename"], "MIDE-605.zh-CN.srt")
            self.assertEqual(len(service.subtitle_preview_calls), 1)
            self.assertEqual(len(service.subtitle_apply_calls), 1)
            self.assertEqual(service.subtitle_apply_calls[0]["candidate"]["url"], "https://subtitle.invalid/private-result")
        finally:
            manager.stop()

    def test_candidate_rejects_media_mismatch(self):
        _service, _store, manager, application = self.build_components()
        try:
            search = application.search_subtitles({"owner_id": "admin", "media_id": "media-1"})
            with self.assertRaises(ApiError) as raised:
                application.preview_subtitle(
                    {
                        "owner_id": "admin",
                        "media_id": "media-2",
                        "search_session_id": search["session_id"],
                        "candidate_id": search["items"][0]["candidate_id"],
                    }
                )
            self.assertEqual(raised.exception.status, 409)
            self.assertEqual(raised.exception.code, "subtitle_media_mismatch")
        finally:
            manager.stop()

    def test_season_search_preview_and_apply_use_per_episode_candidates(self):
        class SeasonManager:
            def __init__(self):
                self.calls = []
                self.retry_calls = []

            def create_task(self, owner_id, media_id, season, targets):
                self.calls.append((owner_id, media_id, season, targets))
                return {"id": "season-task-1", "status": "queued", "targets": targets}, True

            def retry_failed_task(self, owner_id, task_id, media_ids):
                self.retry_calls.append((owner_id, task_id, media_ids))
                return {"id": "season-task-2", "status": "queued"}, True

        service, store, manager, _application = self.build_components()
        season_manager = SeasonManager()
        application = InternalApiApplication(service, store, manager, season_subtitle_manager=season_manager)
        episodes = [
            {"media_id": "episode-1", "episode_key": "S01E01"},
            {"media_id": "episode-2", "episode_key": "S01E02"},
        ]
        try:
            search = application.search_season_subtitles(
                {
                    "owner_id": "admin",
                    "media_id": "episode-1",
                    "season": 1,
                    "title": "测试剧",
                    "limit": 20,
                    "episodes": episodes,
                }
            )
            self.assertEqual(search["detail_url"], "https://subhd.tv/d/35069688")
            self.assertEqual(search["items"][0]["download_count"], 11883)
            self.assertEqual(search["items"][0]["subtitle_group"], "测试字幕组")
            self.assertNotIn("comment_count", search["items"][0])
            self.assertTrue(search["items"][0]["can_apply"])
            self.assertEqual(search["items"][0]["unavailable_reason"], "")
            self.assertTrue(search["items"][0]["can_preview"])
            self.assertEqual(search["items"][0]["preview_unavailable_reason"], "")

            preview = application.preview_subtitle(
                {
                    "owner_id": "admin",
                    "media_id": "episode-2",
                    "search_session_id": search["session_id"],
                    "candidate_id": search["items"][1]["candidate_id"],
                }
            )
            self.assertEqual(preview["content_sample"], "第一行字幕\n第二行字幕")

            applied, created = application.create_season_subtitle_task(
                {
                    "owner_id": "admin",
                    "media_id": "episode-1",
                    "season": 1,
                    "search_session_id": search["session_id"],
                    "episodes": [
                        {**episodes[0], "candidate_id": search["items"][0]["candidate_id"]},
                        {**episodes[1], "candidate_id": search["items"][1]["candidate_id"]},
                    ],
                }
            )
            self.assertTrue(created)
            self.assertEqual(applied["id"], "season-task-1")
            self.assertEqual(len(season_manager.calls), 1)
            targets = season_manager.calls[0][3]
            self.assertEqual([item["candidate"]["media_id"] for item in targets], ["episode-1", "episode-2"])

            retried, retry_created = application.retry_season_subtitle_task(
                "season-task-1",
                {"owner_id": "admin", "media_ids": ["episode-2"]},
            )
            self.assertTrue(retry_created)
            self.assertEqual(retried["id"], "season-task-2")
            self.assertEqual(season_manager.retry_calls, [("admin", "season-task-1", ["episode-2"])])
        finally:
            manager.stop()




class SearchResponseTest(InternalApiTestCase):
    def test_bt4g_search_preserves_the_requested_category(self):
        class RecordingSearchService(FakePipelineService):
            def __init__(self):
                super().__init__()
                self.bt4g_calls = []

            def search_bt4g(self, query, category="movie", limit=20):
                self.bt4g_calls.append((query, category, limit))
                return super().search_bt4g(query, category, limit=limit)

        service = RecordingSearchService()
        _, _, _, application = self.build_components(service)

        response = application.search(
            {"owner_id": "owner-a", "query": "IPZZ-912", "category": "adult", "source": "bt4g", "limit": 200}
        )

        self.assertEqual(service.bt4g_calls, [("IPZZ-912", "adult", 200)])
        self.assertEqual(response["metadata"]["category"], "adult")

    def test_subscription_follow_uses_the_dedicated_follow_search(self):
        class FollowSearchService(FakePipelineService):
            def __init__(self):
                super().__init__()
                self.follow_calls = []

            def search(self, *_args, **_kwargs):
                raise AssertionError("subscription follow must use the dedicated search path")

            def search_subscription_follow(self, query, category, limit=20):
                self.follow_calls.append((query, category, limit))
                return ResultList(
                    [{"title": "Test Show 176 2160p", "download_uri": "magnet:?xt=urn:btih:FOLLOW", "rank": 1}],
                    metadata={"profile": "anime"},
                )

        service = FollowSearchService()
        _, _, _, application = self.build_components(service)
        response = application.search(
            {"owner_id": "owner-a", "query": "Test Show 176", "category": "anime", "source": "default", "subscription_follow": True}
        )

        self.assertEqual(service.follow_calls, [("Test Show 176", "anime", 200)])
        self.assertEqual(response["items"][0]["title"], "Test Show 176 2160p")

    def test_empty_search_is_a_successful_response_with_pansou_capability(self):
        class EmptySearchService(FakePipelineService):
            def search(self, query, category, limit=20):
                return ResultList([], metadata={"profile": category})

        _, _, _, application = self.build_components(EmptySearchService())

        response = application.search(
            {"owner_id": "owner-a", "query": "missing", "category": "movie", "source": "default"}
        )

        self.assertEqual(response["items"], [])
        self.assertTrue(response["capabilities"]["pansou"])

    def test_search_failure_keeps_error_semantics_and_exposes_safe_capabilities(self):
        class FailingSearchService(FakePipelineService):
            def search(self, query, category, limit=20):
                raise TimeoutError("BT4G timed out")

        _, _, _, application = self.build_components(FailingSearchService())

        with self.assertRaises(ApiError) as raised:
            application.search(
                {"owner_id": "owner-a", "query": "missing", "category": "movie", "source": "default"}
            )

        self.assertEqual(raised.exception.status, 502)
        self.assertEqual(raised.exception.code, "search_failed")
        self.assertTrue(raised.exception.details["capabilities"]["pansou"])

    def test_manual_candidate_uses_user_title_without_resource_inspection(self):
        class NoSearchService(FakePipelineService):
            def search(self, query, category, limit=20):
                raise AssertionError("manual candidate must not call search")

        service, _, _, application = self.build_components(NoSearchService())
        response = application.prepare_manual_candidate(
            {
                "owner_id": "owner-a",
                "title": "Manual share task",
                "input": "https://115cdn.com/s/swabc123?password=xy99",
                "category": "movie",
            }
        )

        self.assertEqual(len(response["items"]), 1)
        candidate = response["items"][0]
        self.assertEqual(candidate["source_kind"], "115_share")
        self.assertEqual(candidate["resource_type"], "115_share")
        self.assertEqual(candidate["title"], "Manual share task")
        self.assertEqual(candidate["download_uri"], "https://115cdn.com/s/swabc123?password=xy99")
        self.assertIsNone(candidate["size"])
        self.assertEqual(response["metadata"]["manual_kind"], "115_share")

    def test_manual_candidate_accepts_valid_btih_magnet_without_dn(self):
        _, _, _, application = self.build_components()
        info_hash = "0123456789abcdef0123456789abcdef01234567"
        response = application.prepare_manual_candidate(
            {
                "owner_id": "owner-a",
                "title": "Manual magnet task",
                "input": "magnet:?xt=urn:btih:%s" % info_hash,
                "category": "movie",
            }
        )

        candidate = response["items"][0]
        self.assertEqual(candidate["title"], "Manual magnet task")
        self.assertEqual(candidate["infoHash"], info_hash)
        self.assertEqual(candidate["resource_type"], "magnet")

    def test_manual_candidate_preserves_magnet_display_name_with_spaces(self):
        _, _, _, application = self.build_components()
        info_hash = "cba9085cfbe940ae873dfdf20ab635c064fd274f"
        response = application.prepare_manual_candidate(
            {
                "owner_id": "owner-a",
                "title": "吞噬星空",
                "input": (
                    "magnet:?xt=urn:btih:%s&dn=【高清剧集网发布 www.BPHDTV.com】"
                    "吞噬星空 第5季[第139集]"
                )
                % info_hash,
                "category": "anime",
            }
        )

        candidate = response["items"][0]
        self.assertEqual(candidate["infoHash"], info_hash)
        self.assertNotIn(" ", candidate["download_uri"])
        self.assertIn("第139集", urllib.parse.unquote(candidate["download_uri"]))

    def test_manual_candidate_accepts_valid_ed2k_file_link(self):
        _, _, _, application = self.build_components()
        file_hash = "0123456789abcdef0123456789abcdef"
        uri = "ed2k://|file|Fanren.S01E115.mkv|123456789|%s|/" % file_hash
        response = application.prepare_manual_candidate(
            {
                "owner_id": "owner-a",
                "title": "Manual ED2K task",
                "input": uri,
                "category": "anime",
            }
        )

        candidate = response["items"][0]
        self.assertEqual(candidate["title"], "Manual ED2K task")
        self.assertEqual(candidate["download_uri"], uri)
        self.assertEqual(candidate["infoHash"], file_hash)
        self.assertEqual(candidate["resource_type"], "ed2k")
        self.assertEqual(candidate["size"], 123456789)

    def test_manual_candidate_requires_user_title(self):
        _, _, _, application = self.build_components()
        with self.assertRaises(ApiError) as raised:
            application.prepare_manual_candidate(
                {"owner_id": "owner-a", "input": "https://115.com/s/swabc123", "category": "movie"}
            )
        self.assertEqual(raised.exception.status, 400)
        self.assertEqual(raised.exception.code, "missing_title")

    def test_manual_candidate_rejects_invalid_or_unsupported_input(self):
        _, _, _, application = self.build_components()
        with self.assertRaises(ApiError) as invalid_magnet:
            application.prepare_manual_candidate(
                {"owner_id": "owner-a", "title": "Manual task", "input": "magnet:?xt=urn:btih:short", "category": "movie"}
            )
        self.assertEqual(invalid_magnet.exception.code, "invalid_magnet")

        with self.assertRaises(ApiError) as invalid_ed2k:
            application.prepare_manual_candidate(
                {"owner_id": "owner-a", "title": "Manual task", "input": "ed2k://|file|bad.mkv|12|short|/", "category": "movie"}
            )
        self.assertEqual(invalid_ed2k.exception.code, "invalid_ed2k")

        with self.assertRaises(ApiError) as unsupported:
            application.prepare_manual_candidate(
                {"owner_id": "owner-a", "title": "Manual task", "input": "ordinary text", "category": "movie"}
            )
        self.assertEqual(unsupported.exception.code, "unsupported_manual_input")


class PipelineTargetOverrideTest(InternalApiTestCase):
    def test_service_uses_explicit_target_for_scrape_and_maintenance(self):
        service = PipelineBotService(BotConfig(token="token", allowed_user_ids={1}))

        class Client:
            def __init__(self):
                self.call = None

            def pipeline_scrape_media(self, *args):
                self.call = args
                return {"mode": "smart", "query": "Sintel", "applied_count": 1, "scrape_status": "matched"}

        client = Client()
        service._scrape_msg_media(client, "movie", "media-1", "Sintel", {}, target=TARGET)

        self.assertEqual(client.call[-2:], (TARGET["provider"], TARGET["media_type"]))
        self.assertEqual(
            service._pipeline_maintenance_target("movie", TARGET),
            {
                "category": "movie",
                "library_id": TARGET["library_id"],
                "root_id": TARGET["root_id"],
                "root_openlist_path": TARGET["root_openlist_path"],
            },
        )

    def test_work_upgrade_cleanup_sends_explicit_category(self):
        service = PipelineBotService(BotConfig(token="token", allowed_user_ids={1}))

        class Client:
            def __init__(self):
                self.call = None

            def pipeline_replace_work_source(self, *args):
                self.call = args
                return {"status": "success", "removed": 150, "preserved": 99}

        client = Client()
        service._build_msg_client = lambda: client
        target = target_for("anime", provider="tmdb", media_type="anime")

        result = service.remove_upgrade_target(
            "old-episode",
            "new-episode",
            target,
            upgrade_scope="work",
            new_source_paths=["/115/动漫/吞噬星空-new"],
            category="anime",
        )

        self.assertEqual(result["status"], "success")
        self.assertEqual(
            client.call[2],
            {
                "category": "anime",
                "library_id": target["library_id"],
                "root_id": target["root_id"],
                "root_openlist_path": target["root_openlist_path"],
            },
        )

    def test_import_target_creates_and_verifies_dedicated_folder(self):
        service = PipelineBotService(
            BotConfig(
                token="token",
                allowed_user_ids={1},
                subscription_move_timeout_seconds=1,
                subscription_move_poll_seconds=0,
            )
        )

        class Client115:
            def __init__(self):
                self.created = []
                self.list_calls = []

            def list_all_files(self, folder_id):
                self.list_calls.append(folder_id)
                return []

            def create_folder(self, name, parent_id):
                self.created.append((name, parent_id))
                return {"state": True, "data": {"file_id": "upgrade-folder"}}

            def get_folder_info(self, folder_id):
                return {"state": True, "data": {"file_id": folder_id, "file_name": self.created[0][0]}}

        class OpenList:
            def list_path(self, path, refresh=False):
                return {"code": 200, "data": {"content": []}}

        client = Client115()
        service._build_115_client = lambda _category: client
        service._build_openlist_client = lambda: OpenList()

        staging = service.prepare_import_target("anime", "abcdef1234567890", "吞噬星空", purpose="upgrade")

        self.assertEqual(staging["folder_id"], "upgrade-folder")
        self.assertEqual(staging["folder_name"], "吞噬星空 [upgrade-abcdef123456]")
        self.assertEqual(staging["openlist_path"], "/115/动漫/吞噬星空 [upgrade-abcdef123456]")
        self.assertEqual(client.created[0][1], category_to_folder_id("anime"))
        self.assertEqual(client.list_calls, [])

    def test_duplicate_check_filters_by_explicit_target_library(self):
        config = BotConfig(token="token", allowed_user_ids={1}, msg_enabled=True)
        service = PipelineBotService(config)

        class Client:
            def search_media_works(self, queries, library_id, limit=100):
                return [
                    {"id": "wrong-media", "title": "Sintel", "library_id": "configured-library"},
                    {"id": "target-media", "title": "Sintel", "library_id": TARGET["library_id"]},
                ]

        service._build_msg_client = lambda: Client()
        duplicate = service.check_duplicate(
            "movie",
            "Sintel",
            {"title": "Sintel", "download_uri": "magnet:?xt=urn:btih:ABC"},
            target=TARGET,
        )

        self.assertEqual(duplicate["media_id"], "target-media")
        self.assertTrue(duplicate["can_force"])

    def test_upgrade_target_must_match_explicit_library_and_root(self):
        config = BotConfig(token="token", allowed_user_ids={1}, msg_enabled=True)
        service = PipelineBotService(config)

        class Client:
            def get_media(self, media_id):
                return {
                    "id": media_id,
                    "library_id": TARGET["library_id"],
                    "library_root_id": TARGET["root_id"],
                    "title": "Sintel",
                }

        service._build_msg_client = lambda: Client()
        media = service.validate_upgrade_target("media-existing", TARGET)
        self.assertEqual(media["id"], "media-existing")

        with self.assertRaisesRegex(ValueError, "不属于当前媒体库"):
            service.validate_upgrade_target("media-existing", {**TARGET, "library_id": "other-library"})
        with self.assertRaisesRegex(ValueError, "不属于当前入库目录"):
            service.validate_upgrade_target("media-existing", {**TARGET, "root_id": "other-root"})

    def test_submit_requires_explicit_target_folder_id(self):
        service = PipelineBotService(BotConfig(token="token", allowed_user_ids={1}))

        class Client:
            def __init__(self):
                self.folder_id = None

            def add_offline_urls(self, urls, folder_id):
                self.folder_id = folder_id
                return {"state": True, "data": [{"info_hash": "ABC", "state": True, "code": 0}]}

        client = Client()
        service._call_115 = lambda category, callback: callback(client)
        with self.assertRaisesRegex(ValueError, "目标目录 ID 缺失"):
            service.submit("movie", "magnet:?xt=urn:btih:ABC")
        service.submit("movie", "magnet:?xt=urn:btih:ABC", target_folder_id="task-folder")

        self.assertEqual(client.folder_id, "task-folder")


class ImportPersistenceTest(InternalApiTestCase):
    def test_needs_attention_is_final_and_retries_without_resubmitting_completed_transfer(self):
        service, store, manager, _application = self.build_components()
        task, _ = store.create_import(
            "owner-a",
            "needs-attention-retry",
            {"category": "movie", "title": "珍藏包"},
        )
        preserved = {
            "task": {
                "info_hash": "completed-transfer",
                "status_name": "success",
                "msg_sync_status": "needs_attention",
                "msg_ingest_status": "needs_attention",
                "msg_error": "目标树在10分钟内未收敛",
                "import_target_openlist_path": "/115/电影/珍藏包 [import-abc]",
            }
        }
        store.finish_import(
            task["id"],
            "needs_attention",
            "needs_attention",
            result=preserved,
            error="目标树在10分钟内未收敛",
            info_hash="completed-transfer",
        )

        final = manager.get_import("owner-a", task["id"])
        self.assertEqual(final["status"], "needs_attention")
        retried = manager.retry_import("owner-a", task["id"])

        self.assertEqual((retried["status"], retried["stage"]), ("queued", "queued"))
        self.assertEqual(retried["info_hash"], "completed-transfer")
        self.assertEqual(retried["result"]["task"]["msg_sync_status"], "running")
        self.assertEqual(retried["result"]["task"]["msg_ingest_status"], "needs_attention")
        self.assertEqual(service.submit_uris, [])

    def test_manual_magnet_candidate_creates_existing_import_task(self):
        service, _store, manager, application = self.build_components()
        info_hash = "0123456789abcdef0123456789abcdef01234567"
        magnet = "magnet:?xt=urn:btih:%s" % info_hash
        preview = application.prepare_manual_candidate(
            {"owner_id": "owner-a", "title": "Manual magnet task", "input": magnet, "category": "movie"}
        )
        payload = self.import_payload(
            preview["session_id"],
            preview["items"][0]["candidate_id"],
        )
        payload["download_uri"] = "magnet:?xt=urn:btih:ffffffffffffffffffffffffffffffffffffffff"
        task, created = manager.create_import("owner-a", "manual-magnet", payload)

        self.assertTrue(created)
        self.assertEqual(task["request"]["query"], "Manual magnet task")
        self.assertEqual(task["request"]["candidate"]["title"], "Manual magnet task")
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed")
        self.assertEqual(service.submit_uris, [magnet])

    def test_manual_share_candidate_persists_user_title_before_task_creation(self):
        service, _store, manager, application = self.build_components()
        preview = application.prepare_manual_candidate(
            {"owner_id": "owner-a", "title": "Manual share task", "input": "https://115.com/s/swabc123", "category": "tv"}
        )
        task, created = manager.create_import(
            "owner-a",
            "manual-share",
            self.import_payload(
                preview["session_id"],
                preview["items"][0]["candidate_id"],
                category="tv",
                target=target_for("tv"),
            ),
        )

        self.assertTrue(created)
        self.assertEqual(task["request"]["query"], "Manual share task")
        self.assertEqual(task["request"]["candidate"]["title"], "Manual share task")

    def test_upgrade_target_scrape_queries_prefer_exact_tmdb_id(self):
        self.assertEqual(
            upgrade_target_scrape_queries(
                {"tmdb_id": 608, "title": "黑衣人2", "original_name": "Men in Black II"},
                {"provider": "tmdb"},
            ),
            ["[tmdbid-608]", "黑衣人2", "Men in Black II"],
        )

    def test_persisted_candidate_controls_download_uri_and_target_is_forwarded(self):
        service, store, manager, application = self.build_components()
        session_id, candidate_id, search = self.search_candidate(application)
        payload = self.import_payload(session_id, candidate_id)
        payload["download_uri"] = "magnet:?xt=urn:btih:BROWSER_FORGED"
        task, created = manager.create_import("owner-a", "key-1", payload)
        duplicate, duplicate_created = manager.create_import("owner-a", "key-1", payload)

        self.assertTrue(created)
        self.assertFalse(duplicate_created)
        self.assertEqual(duplicate["id"], task["id"])
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed")
        self.assertEqual(completed["result"]["msg_media_id"], completed["msg_media_id"])
        self.assertEqual(completed["message"], "导入完成")
        self.assertEqual(completed["msg_media_title"], "MSG sintel")
        self.assertEqual(service.submit_uris, [search["items"][0]["download_uri"]])
        self.assertNotEqual(service.submit_uris[0], payload["download_uri"])
        self.assertEqual(service.import_prepare_calls, [("movie", task["id"], "sintel", "import")])
        self.assertEqual(service.submit_target_folder_ids, ["import-folder-" + task["id"]])
        self.assertEqual(
            completed["result"]["task"]["import_target_openlist_path"],
            category_to_openlist_path("movie").rstrip("/") + "/Import-" + task["id"],
        )
        self.assertEqual(service.sync_targets, [TARGET])
        self.assertEqual(completed["request"]["target"], TARGET)
        self.assertEqual(
            search["capabilities"],
            {"pansou": True, "bt4g": True, "llm_rerank": False},
        )
        self.assertEqual(search["metadata"]["capabilities"], search["capabilities"])
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute(
                "update internal_api_search_sessions set expires_at = ? where id = ?",
                (int(time.time()) - 1, session_id),
            )
            conn.commit()
        finally:
            conn.close()
        repeated, repeated_created = manager.create_import("owner-a", "key-1", payload)
        self.assertFalse(repeated_created)
        self.assertEqual(repeated["id"], task["id"])
        self.assertEqual(len(service.duplicate_calls), 1)

    def test_candidate_and_import_access_are_owner_isolated(self):
        service, store, manager, application = self.build_components()
        session_id, candidate_id, _ = self.search_candidate(application, owner_id="owner-a")
        payload = self.import_payload(session_id, candidate_id)
        with self.assertRaisesRegex(ApiError, "search session not found"):
            manager.create_import("owner-b", "key-b", payload)

        task, _ = manager.create_import("owner-a", "key-a", payload)
        with self.assertRaisesRegex(ApiError, "import task not found"):
            manager.get_import("owner-b", task["id"])
        with self.assertRaisesRegex(ApiError, "import task not found"):
            manager.cancel_import("owner-b", task["id"])
        with self.assertRaisesRegex(ApiError, "import task not found"):
            manager.retry_import("owner-b", task["id"])

    def test_expired_session_and_candidate_from_another_session_are_rejected(self):
        service = FakePipelineService()
        store = InternalApiStore(self.db_path, search_ttl_seconds=1)
        manager = ImportTaskManager(service, store, poll_seconds=0.01)
        application = InternalApiApplication(service, store, manager)
        first_session, first_candidate, _ = self.search_candidate(application, query="first")
        second_session, second_candidate, _ = self.search_candidate(application, query="second")

        wrong_session_payload = self.import_payload(first_session, second_candidate)
        with self.assertRaisesRegex(ApiError, "search candidate not found"):
            manager.create_import("owner-a", "wrong-session", wrong_session_payload)

        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute(
                "update internal_api_search_sessions set expires_at = ? where id = ?",
                (int(time.time()) - 1, first_session),
            )
            conn.commit()
        finally:
            conn.close()
        with self.assertRaisesRegex(ApiError, "search session expired"):
            manager.create_import("owner-a", "expired", self.import_payload(first_session, first_candidate))

    def test_idempotency_conflict_is_explicit(self):
        service, store, manager, application = self.build_components()
        session_id, candidate_id, _ = self.search_candidate(application)
        manager.create_import("owner-a", "same-key", self.import_payload(session_id, candidate_id))
        changed = self.import_payload(session_id, candidate_id, target={**TARGET, "root_id": "other-root"})
        with self.assertRaisesRegex(ApiError, "different request"):
            manager.create_import("owner-a", "same-key", changed)

    def test_unconfigured_target_path_is_rejected_before_duplicate_or_submit(self):
        service, store, manager, application = self.build_components()
        session_id, candidate_id, _ = self.search_candidate(application)
        payload = self.import_payload(
            session_id,
            candidate_id,
            target={**TARGET, "root_openlist_path": "/115/not-configured"},
        )

        with self.assertRaises(ApiError) as raised:
            manager.create_import("owner-a", "bad-target", payload)
        self.assertEqual(raised.exception.status, 409)
        self.assertEqual(raised.exception.code, "target_transfer_not_configured")
        self.assertEqual(service.duplicate_calls, [])
        self.assertEqual(service.submit_uris, [])

    def test_other_library_movie_search_uses_configured_other_transfer_target(self):
        service, store, manager, application = self.build_components()
        session_id, candidate_id, _ = self.search_candidate(application, category="movie")
        root = category_to_msg_library_root("other")
        target = target_for(
            "other", library_id=root["library_id"], root_id=root["root_id"], provider="tmdb", media_type="movie"
        )
        payload = self.import_payload(session_id, candidate_id, target=target)
        expected_target = {**target, "scrape_enabled": root["scrape_enabled"]}

        task, created = manager.create_import("owner-a", "other-library", payload)
        self.assertTrue(created)
        self.assertEqual(task["request"]["category"], "other")
        self.assertEqual(task["request"]["search_category"], "movie")
        self.assertEqual(task["request"]["target"], expected_target)
        bot = PipelineBotService(BotConfig(token="token", allowed_user_ids={1}))
        self.assertEqual(bot._msg_target("other", task["request"]["target"])["scrape_enabled"], root["scrape_enabled"])
        repeated, repeated_created = manager.create_import("owner-a", "other-library", payload)
        self.assertFalse(repeated_created)
        self.assertEqual(repeated["id"], task["id"])
        with self.assertRaises(ApiError) as raised:
            manager.create_import("owner-a", "other-library", {**payload, "category": "other"})
        self.assertEqual(raised.exception.code, "idempotency_conflict")

        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()
        self.assertEqual(completed["status"], "completed")
        self.assertEqual(service.import_prepare_calls, [("other", task["id"], "sintel", "import")])
        self.assertEqual(service.sync_targets, [expected_target])

    def test_other_library_transfer_uses_custom_configured_path(self):
        service, store, manager, application = self.build_components()
        session_id, candidate_id, _ = self.search_candidate(application, category="other")
        root = category_to_msg_library_root("other")
        target = target_for(
            "other", library_id=root["library_id"], root_id=root["root_id"], root_openlist_path="/custom/misc/"
        )
        configured_paths = {category: category_to_openlist_path(category) for category in ("movie", "other")}
        configured_paths["other"] = "/custom/misc"
        with mock.patch("pipeline.internal_api.category_to_openlist_path", side_effect=configured_paths.__getitem__):
            task, _ = manager.create_import(
                "owner-a", "custom-other-library", self.import_payload(session_id, candidate_id, category="other", target=target)
            )
        self.assertEqual(task["request"]["category"], "other")
        self.assertEqual(task["request"]["target"]["root_openlist_path"], "/custom/misc")

    def test_existing_import_without_search_category_remains_idempotent(self):
        service, store, manager, application = self.build_components()
        session_id, candidate_id, _ = self.search_candidate(application)
        payload = self.import_payload(session_id, candidate_id)
        task, _ = manager.create_import("owner-a", "existing-import", payload)
        legacy_request = dict(task["request"])
        legacy_request.pop("search_category")
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute(
                "update internal_api_imports set request_json = ? where id = ?",
                (json.dumps(legacy_request), task["id"]),
            )
            conn.commit()
        finally:
            conn.close()
        repeated, created = manager.create_import("owner-a", "existing-import", payload)
        self.assertFalse(created)
        self.assertEqual(repeated["id"], task["id"])
        self.assertEqual(len(service.duplicate_calls), 1)

    def test_existing_other_import_without_scrape_policy_remains_idempotent(self):
        service, store, manager, application = self.build_components()
        session_id, candidate_id, _ = self.search_candidate(application, category="other")
        root = category_to_msg_library_root("other")
        target = target_for("other", library_id=root["library_id"], root_id=root["root_id"])
        payload = self.import_payload(session_id, candidate_id, category="other", target=target)
        task, _ = manager.create_import("owner-a", "existing-other-import", payload)
        legacy_request = dict(task["request"])
        legacy_request.pop("search_category")
        legacy_request["target"].pop("scrape_enabled")
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute(
                "update internal_api_imports set request_json = ? where id = ?",
                (json.dumps(legacy_request), task["id"]),
            )
            conn.commit()
        finally:
            conn.close()
        repeated, created = manager.create_import("owner-a", "existing-other-import", payload)
        self.assertFalse(created)
        self.assertEqual(repeated["id"], task["id"])
        self.assertEqual(len(service.duplicate_calls), 1)

    def test_other_library_still_requires_configured_identity_and_path(self):
        service, store, manager, application = self.build_components()
        session_id, candidate_id, _ = self.search_candidate(application)
        root = category_to_msg_library_root("other")
        target = target_for("other", library_id=root["library_id"], root_id=root["root_id"])
        for index, updates in enumerate(
            (
                {"library_id": "unconfigured-library"},
                {"root_id": "unconfigured-root"},
                {"root_openlist_path": category_to_openlist_path("movie")},
            )
        ):
            with self.subTest(updates=updates):
                with self.assertRaises(ApiError) as raised:
                    manager.create_import(
                        "owner-a", "wrong-other-target-%d" % index,
                        self.import_payload(session_id, candidate_id, target={**target, **updates}),
                    )
                self.assertEqual(raised.exception.code, "target_transfer_not_configured")
        self.assertEqual(service.duplicate_calls, [])
        self.assertEqual(service.submit_uris, [])

    def test_other_library_does_not_bypass_search_category_check(self):
        service, store, manager, application = self.build_components()
        session_id, candidate_id, _ = self.search_candidate(application, category="tv")
        root = category_to_msg_library_root("other")
        target = target_for("other", library_id=root["library_id"], root_id=root["root_id"])
        with self.assertRaises(ApiError) as raised:
            manager.create_import(
                "owner-a", "wrong-other-search-category", self.import_payload(session_id, candidate_id, target=target)
            )
        self.assertEqual(raised.exception.code, "category_mismatch")
        self.assertEqual(service.duplicate_calls, [])
        self.assertEqual(service.submit_uris, [])

    def test_weak_duplicate_requires_force_then_submits(self):
        duplicate = {
            "level": "weak",
            "reason": "mediastation_title",
            "source": "MediaStationGo",
            "title": "Sintel",
            "media_id": "media-existing",
            "can_force": True,
            "path": "/sensitive/path",
        }
        service, store, manager, application = self.build_components(FakePipelineService(duplicate=duplicate))
        session_id, candidate_id, _ = self.search_candidate(application)
        payload = self.import_payload(session_id, candidate_id)

        with self.assertRaises(ApiError) as raised:
            manager.create_import("owner-a", "weak-duplicate", payload)
        self.assertEqual(raised.exception.status, 409)
        self.assertEqual(
            raised.exception.details["duplicate"],
            {
                "level": "weak",
                "reason": "mediastation_title",
                "source": "MediaStationGo",
                "title": "Sintel",
                "media_id": "media-existing",
                "can_force": True,
            },
        )
        self.assertEqual(service.submit_uris, [])
        payload["force_duplicate"] = True
        task, _ = manager.create_import("owner-a", "weak-duplicate-forced", payload)
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()
        self.assertEqual(completed["status"], "completed")
        self.assertEqual(len(service.submit_uris), 1)
        self.assertEqual(service.duplicate_calls[-1][3], TARGET)

    def test_post_ingest_enhancement_runs_after_core_import_and_reuses_download(self):
        service, store, manager, application = self.build_components(
            FakePipelineService(defer_enhancements=True)
        )
        session_id, candidate_id, _ = self.search_candidate(application)
        task, _ = manager.create_import("owner-a", "deferred-enhancement", self.import_payload(session_id, candidate_id))
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
            deadline = time.time() + 3
            while time.time() < deadline:
                completed = manager.get_import("owner-a", task["id"])
                task_result = (completed.get("result") or {}).get("task") or {}
                if task_result.get("post_enhancement_status") == "success":
                    break
                time.sleep(0.01)
        finally:
            manager.stop()

        task_result = (completed.get("result") or {}).get("task") or {}
        self.assertEqual(completed["status"], "completed")
        self.assertEqual(task_result.get("post_enhancement_status"), "success")
        self.assertEqual(len(service.submit_uris), 1)
        self.assertEqual(len(service.sync_input_tasks), 2)
        self.assertTrue(service.sync_input_tasks[0].get("defer_enhancements"))
        self.assertTrue(service.sync_input_tasks[1].get("post_enhancement_execution"))
        self.assertEqual(service.sync_results[0]["msg_scrape_status"], "deferred")
        self.assertEqual(service.sync_results[1]["msg_scrape_status"], "success")
        self.assertEqual(len(service.post_enhancement_calls), 1)

    def test_historical_post_enhancement_false_success_is_queued_for_repair(self):
        from pipeline.internal_api import post_enhancement_needs_run, restore_deferred_post_enhancement_stages

        service, store, manager, _application = self.build_components()
        task, _ = store.create_import(
            "owner-a", "historical-false-success", {"category": "movie", "title": "Historical False Success"}
        )
        historical = {
            "info_hash": "historical-hash",
            "status_name": "success",
            "msg_sync_status": "success",
            "msg_scrape_status": "skipped",
            "msg_scrape_reason": "post_ingest_deferred",
            "post_enhancement_status": "success",
        }
        store.finish_import(task["id"], "completed", "completed", result={"task": historical})

        pending = store.list_pending_post_enhancements()
        self.assertEqual([item["id"] for item in pending], [task["id"]])
        self.assertTrue(post_enhancement_needs_run(historical))
        restore_deferred_post_enhancement_stages(historical)
        self.assertEqual(historical["msg_scrape_status"], "deferred")
        self.assertNotIn("msg_scrape_reason", historical)

        manager._run_post_enhancement(task)
        repaired = (store.get_import("owner-a", task["id"])["result"] or {}).get("task") or {}
        self.assertEqual(repaired.get("post_enhancement_status"), "success")
        self.assertEqual(repaired.get("msg_scrape_status"), "success")
        self.assertNotIn("msg_scrape_reason", repaired)
        self.assertEqual(service.submit_uris, [])

    def test_failed_post_ingest_enhancement_is_retryable_without_resubmit(self):
        service, store, manager, application = self.build_components(
            FakePipelineService(defer_enhancements=True, post_enhancement_error="scrape unavailable")
        )
        session_id, candidate_id, _ = self.search_candidate(application)
        task, _ = manager.create_import("owner-a", "deferred-enhancement-fail", self.import_payload(session_id, candidate_id))
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
            deadline = time.time() + 3
            while time.time() < deadline:
                completed = manager.get_import("owner-a", task["id"])
                task_result = (completed.get("result") or {}).get("task") or {}
                if task_result.get("post_enhancement_status") == "failed":
                    break
                time.sleep(0.01)
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed_with_warning")
        self.assertEqual((completed["result"] or {}).get("task", {}).get("post_enhancement_status"), "failed")
        service.post_enhancement_error = ""
        retried = manager.retry_import("owner-a", task["id"])
        self.assertEqual((retried["status"], retried["stage"]), ("queued", "post_enhancement"))
        manager.start()
        try:
            resolved = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()
        self.assertEqual(resolved["status"], "completed")
        self.assertEqual(len(service.submit_uris), 1)
        self.assertEqual(len(service.post_enhancement_calls), 2)

    def test_strong_duplicate_cannot_be_forced_and_never_submits(self):
        duplicate = {
            "level": "strong",
            "reason": "mediastation_code",
            "source": "MediaStationGo",
            "title": "SSIS-218",
            "media_id": "media-strong",
            "can_force": False,
        }
        service, store, manager, application = self.build_components(FakePipelineService(duplicate=duplicate))
        session_id, candidate_id, _ = self.search_candidate(application, query="SSIS-218", category="adult")
        payload = self.import_payload(session_id, candidate_id, category="adult", target=target_for("adult"))
        payload["force_duplicate"] = True

        with self.assertRaises(ApiError) as raised:
            manager.create_import("owner-a", "strong-duplicate", payload)
        self.assertEqual(raised.exception.status, 409)
        self.assertFalse(raised.exception.details["duplicate"]["can_force"])
        self.assertEqual(raised.exception.details["duplicate"]["media_id"], "media-strong")
        self.assertEqual(service.submit_uris, [])

    def test_upgrade_allows_only_the_selected_duplicate_media(self):
        duplicate = {
            "level": "strong",
            "reason": "mediastation_code",
            "source": "MediaStationGo",
            "title": "SSIS-218",
            "media_id": "media-upgrade-target",
            "can_force": False,
        }
        service, store, manager, application = self.build_components(FakePipelineService(duplicate=duplicate))
        session_id, candidate_id, _ = self.search_candidate(application, query="SSIS-218", category="adult")
        payload = self.import_payload(session_id, candidate_id, category="adult", target=target_for("adult"))
        payload["upgrade_media_id"] = "media-upgrade-target"

        task, _ = manager.create_import("owner-a", "adult-upgrade", payload)
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed")
        self.assertEqual(service.upgrade_target_calls[-1], ("media-upgrade-target", target_for("adult")))
        self.assertEqual(service.sync_titles[-1], "Upgrade Target")
        self.assertEqual(service.sync_scrape_queries[-1], ["Upgrade Target"])
        self.assertEqual(service.sync_upgrade_media_ids[-1], "media-upgrade-target")
        self.assertEqual(len(service.submit_uris), 1)

    def test_upgrade_can_move_selected_old_version_to_recycle_bin(self):
        duplicate = {
            "level": "strong",
            "reason": "mediastation_code",
            "source": "MediaStationGo",
            "title": "SSIS-218",
            "media_id": "media-upgrade-target",
            "can_force": False,
        }
        service, store, manager, application = self.build_components(FakePipelineService(duplicate=duplicate))
        session_id, candidate_id, _ = self.search_candidate(application, query="SSIS-218", category="adult")
        payload = self.import_payload(session_id, candidate_id, category="adult", target=target_for("adult"))
        payload["upgrade_media_id"] = "media-upgrade-target"
        payload["keep_old_version"] = False

        task, _ = manager.create_import("owner-a", "adult-upgrade-replace", payload)
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed")
        self.assertEqual(
            service.upgrade_remove_calls,
            [("media-upgrade-target", completed["msg_media_id"], target_for("adult"), "media", [], "adult")],
        )
        self.assertEqual(completed["result"]["upgrade_cleanup"]["status"], "removed")

    def test_upgrade_cleanup_failure_keeps_old_version_and_reports_warning(self):
        duplicate = {
            "level": "strong",
            "reason": "mediastation_code",
            "source": "MediaStationGo",
            "title": "SSIS-218",
            "media_id": "media-upgrade-target",
            "can_force": False,
        }
        service, store, manager, application = self.build_components(
            FakePipelineService(duplicate=duplicate, upgrade_remove_error="MSG recycle unavailable")
        )
        session_id, candidate_id, _ = self.search_candidate(application, query="SSIS-218", category="adult")
        payload = self.import_payload(session_id, candidate_id, category="adult", target=target_for("adult"))
        payload["upgrade_media_id"] = "media-upgrade-target"
        payload["keep_old_version"] = False

        task, _ = manager.create_import("owner-a", "adult-upgrade-warning", payload)
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed_with_warning")
        self.assertIn("旧片源移入回收站失败", completed["error"])
        self.assertTrue(completed["msg_media_id"])

    def test_warning_retry_starts_at_subtitle_stage_without_resubmitting(self):
        service, store, manager, application = self.build_components(FakePipelineService(warning=True))
        session_id, candidate_id, _ = self.search_candidate(application)
        task, _ = manager.create_import("owner-a", "subtitle-warning-retry", self.import_payload(session_id, candidate_id))
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed_with_warning")
        self.assertEqual(completed["result"]["task"]["subtitle_match_status"], "failed")
        self.assertEqual(len(service.submit_uris), 1)
        self.assertEqual(len(service.sync_input_tasks), 1)

        service.warning = False
        retried = manager.retry_import("owner-a", task["id"])
        self.assertEqual((retried["status"], retried["stage"]), ("queued", "subtitles"))

        manager.start()
        try:
            resolved = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(resolved["status"], "completed")
        self.assertEqual(len(service.submit_uris), 1)
        self.assertEqual(len(service.sync_input_tasks), 2)
        self.assertEqual(service.sync_input_tasks[-1]["subtitle_match_status"], "failed")

    def test_upgrade_retry_before_ingest_resumes_sync_and_preserves_completed_transfer(self):
        for failed_stage in ("transfer_verify", "import_target_finalize", ""):
            with self.subTest(failed_stage=failed_stage):
                service, store, manager, application = self.build_components()
                session_id, candidate_id, _ = self.search_candidate(
                    application, query="EXAMPLE-101", category="adult"
                )
                payload = self.import_payload(
                    session_id, candidate_id, category="adult", target=target_for("adult")
                )
                payload.update(upgrade_media_id="media-upgrade-target", keep_old_version=False)
                task, _ = manager.create_import(
                    "owner-a", "upgrade-before-ingest-" + failed_stage, payload
                )
                original_sync = service.sync_completed_task

                def fail_before_ingest(category, title, offline_task, progress_callback=None, **kwargs):
                    progress = {
                        **offline_task,
                        "msg_sync_status": "failed",
                        "msg_error": "OpenList TLS handshake timeout",
                    }
                    if failed_stage:
                        progress[failed_stage + "_status"] = "failed"
                        progress[failed_stage + "_error"] = progress["msg_error"]
                    progress_callback(progress)
                    return progress

                with mock.patch.object(service, "sync_completed_task", side_effect=fail_before_ingest):
                    manager.start()
                    try:
                        failed = self.wait_final(manager, "owner-a", task["id"])
                    finally:
                        manager.stop()

                self.assertEqual(failed["status"], "failed")
                self.assertFalse(failed["msg_media_id"])
                self.assertEqual(service.upgrade_remove_calls, [])
                self.assertEqual(len(service.submit_uris), 1)

                # Earlier retries can already have persisted the wrong resume stage.
                failed_result = dict(failed["result"], retry_from_stage="removing_old_version")
                store.finish_import(
                    task["id"], "failed", "failed", result=failed_result,
                    error=failed["error"], info_hash=failed["info_hash"],
                )
                retried = manager.retry_import("owner-a", task["id"])
                self.assertIn(retried["stage"], {"queued", "syncing"})
                self.assertNotEqual(retried["result"].get("retry_from_stage"), "removing_old_version")
                self.assertEqual(retried["info_hash"], failed["info_hash"])
                self.assertEqual(retried["result"]["import_target"], failed_result["import_target"])

                def complete_sync(category, title, offline_task, **kwargs):
                    progress = dict(offline_task)
                    if failed_stage:
                        progress[failed_stage + "_status"] = "success"
                        progress[failed_stage + "_error"] = None
                    self.assertEqual(service.upgrade_remove_calls, [])
                    return original_sync(category, title, progress, **kwargs)

                with mock.patch.object(service, "sync_completed_task", side_effect=complete_sync):
                    manager.start()
                    try:
                        completed = self.wait_final(manager, "owner-a", task["id"])
                    finally:
                        manager.stop()

                self.assertEqual(completed["status"], "completed")
                self.assertTrue(completed["msg_media_id"])
                self.assertEqual(len(service.submit_uris), 1)
                self.assertEqual(service.reset_resubmit_calls, [])
                self.assertEqual(len(service.upgrade_remove_calls), 1)
                self.assertEqual(service.upgrade_remove_calls[0][1], completed["msg_media_id"])
                self.assertEqual(len(service.sync_input_tasks), 1)

    def test_upgrade_warning_retry_starts_at_cleanup_without_resyncing(self):
        duplicate = {
            "level": "strong",
            "reason": "mediastation_code",
            "source": "MediaStationGo",
            "title": "SSIS-218",
            "media_id": "media-upgrade-target",
            "can_force": False,
        }
        service, store, manager, application = self.build_components(
            FakePipelineService(duplicate=duplicate, upgrade_remove_error="MSG recycle unavailable")
        )
        session_id, candidate_id, _ = self.search_candidate(application, query="SSIS-218", category="adult")
        payload = self.import_payload(session_id, candidate_id, category="adult", target=target_for("adult"))
        payload["upgrade_media_id"] = "media-upgrade-target"
        payload["keep_old_version"] = False
        task, _ = manager.create_import("owner-a", "upgrade-warning-retry", payload)
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed_with_warning")
        self.assertEqual(len(service.submit_uris), 1)
        self.assertEqual(len(service.sync_input_tasks), 1)
        self.assertEqual(len(service.upgrade_remove_calls), 1)

        service.upgrade_remove_error = None
        retried = manager.retry_import("owner-a", task["id"])
        self.assertEqual((retried["status"], retried["stage"]), ("queued", "removing_old_version"))

        manager.start()
        try:
            resolved = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(resolved["status"], "completed")
        self.assertEqual(len(service.submit_uris), 1)
        self.assertEqual(len(service.sync_input_tasks), 1)
        self.assertEqual(len(service.upgrade_remove_calls), 2)

    def test_cloud_subtitle_retry_uses_existing_media_and_updates_historical_warning(self):
        service, store, manager, application = self.build_components()
        session_id, candidate_id, _ = self.search_candidate(application)
        task, _ = manager.create_import("owner-a", "historical-subtitle-warning", self.import_payload(session_id, candidate_id))
        old_error = "openlist: read strm returned http 401"
        old_warning = "msg_cloud_subtitle failed: " + old_error
        media_id = "existing-media"
        result = {
            "msg_media_id": media_id,
            "warning_stage": "",
            "warnings": [old_warning],
            "task": {
                "status_name": "success",
                "msg_ingest_job_id": "original-ingest",
                "msg_media_id": media_id,
                "msg_sync_status": "success",
                "msg_cloud_subtitle_status": "failed",
                "msg_cloud_subtitle_error": old_error,
                "post_enhancement_status": "success",
            },
        }
        store.finish_import(
            task["id"], "completed_with_warning", "completed_with_warning", result=result,
            error=old_warning, info_hash="existing-hash", msg_media_id=media_id,
        )
        transport = mock.Mock()
        transport.request.side_effect = [
            {"tracks": []}, MediaStationApiError(502, "current subtitle download error"),
            {"tracks": []}, {"status": "success", "media_id": media_id, "cached": 1},
            {"tracks": [{"source": "cloud-media"}]},
        ]
        client = MediaStationClient("http://msg.invalid/api", "test", "test", transport=transport)
        client.access_token = "test-token"

        with mock.patch.object(service, "ensure_msg_cloud_subtitles", client.ensure_cloud_subtitles, create=True):
            retried = manager.retry_import("owner-a", task["id"])
            self.assertEqual(retried["stage"], "cloud_subtitles")
            self.assertEqual(retried["result"]["task"]["msg_sync_status"], "success")
            manager.start()
            try:
                failed = self.wait_final(manager, "owner-a", task["id"])
                self.assertEqual(failed["status"], "completed_with_warning")
                self.assertIn("current subtitle download error", failed["error"])
                self.assertNotIn(old_error, failed["error"])
                manager.retry_import("owner-a", task["id"])
                recovered = self.wait_final(manager, "owner-a", task["id"])
            finally:
                manager.stop()

        self.assertEqual(recovered["status"], "completed")
        self.assertFalse(recovered["error"])
        self.assertEqual(recovered["info_hash"], "existing-hash")
        self.assertEqual(recovered["msg_media_id"], media_id)
        self.assertEqual(recovered["result"]["task"]["msg_ingest_job_id"], "original-ingest")
        self.assertEqual(recovered["result"]["task"]["msg_cloud_subtitle_status"], "success")
        self.assertNotIn("warnings", recovered["result"])
        self.assertEqual(service.submit_uris, [])
        self.assertEqual(service.sync_input_tasks, [])

        client.ensure_cloud_subtitles(media_id)
        base = "http://msg.invalid/api/media/existing-media/subtitles"
        self.assertEqual([call.args[:2] for call in transport.request.call_args_list], [
            ("GET", base), ("POST", base + "/cloud-refresh"),
            ("GET", base), ("POST", base + "/cloud-refresh"), ("GET", base),
        ])

    def test_cloud_subtitle_retry_polls_original_ingest_and_preserves_other_warnings(self):
        service, store, manager, application = self.build_components(FakePipelineService(defer_enhancements=True))
        session_id, candidate_id, _ = self.search_candidate(application, category="tv")
        task, _ = manager.create_import(
            "owner-a", "episode-subtitle-warning", self.import_payload(session_id, candidate_id, category="tv", target=target_for("tv")),
        )
        job_id = "original-ingest"
        transport = mock.Mock()
        client = MediaStationClient("http://msg.invalid/api", "test", "test", transport=transport)
        client.access_token = "test-token"
        sync = service.sync_completed_task
        responses = iter([
            ("GET", "running", "pending", None),
            ("GET", "failed", "failed", "S01E02 subtitle download failed"),
            ("POST", "pending", "pending", None),
            ("GET", "failed", "failed", "S01E02 subtitle still unavailable"),
            ("POST", "running", "pending", None),
            ("GET", "success", "success", None),
        ])
        retry_keys = []

        def items(media_id, second_status):
            return [
                {"media_id": media_id, "status": "success", "cached": 1},
                {"media_id": "episode-02", "status": second_status},
                {"media_id": "episode-03", "status": "success", "cached": 0},
            ]

        def sync_with_batch(*args, **kwargs):
            synced = sync(*args, **kwargs)
            synced.update(
                msg_ingest_job_id=job_id,
                msg_cloud_subtitle_status="running",
                msg_cloud_subtitle_items=items(synced["msg_media_id"], "pending"),
            )
            return synced

        def request(method, url, **kwargs):
            expected_method, status, second_status, error = next(responses)
            self.assertEqual(method, expected_method)
            base = "http://msg.invalid/api/pipeline/ingest/" + job_id
            if method == "POST":
                self.assertEqual(url, base + "/subtitles/retry")
                retry_keys.append(kwargs["data"]["retry_key"])
            else:
                self.assertEqual(url, base)
            return {"code": 0, "data": {"id": job_id, "status": "completed", "result": {
                "cloud_subtitle_status": status,
                "cloud_subtitle_error": error,
                "cloud_subtitle_items": items(service.sync_results[-1]["msg_media_id"], second_status),
                "cloud_subtitle_retry_key": retry_keys[-1] if retry_keys else None,
            }}}

        transport.request.side_effect = request
        with mock.patch.object(service, "sync_completed_task", side_effect=sync_with_batch), \
                mock.patch.object(service, "_build_msg_client", return_value=client, create=True), \
                mock.patch.object(service, "msg_ingest_cloud_subtitle_batch", create=True,
                                  side_effect=lambda *args: PipelineBotService.msg_ingest_cloud_subtitle_batch(service, *args)):
            manager.start()
            try:
                deadline = time.monotonic() + 3
                while time.monotonic() < deadline:
                    initial = manager.get_import("owner-a", task["id"])
                    if initial["status"] == "completed_with_warning":
                        break
                    time.sleep(0.01)
                self.assertEqual(initial["status"], "completed_with_warning")
                self.assertIn("S01E02 subtitle download failed", initial["error"])
                self.assertEqual(initial["result"]["warning_stage"], "cloud_subtitles")
                other_warning = "other post-ingest warning"
                initial["result"]["warnings"].append(other_warning)
                store.update_completed_result(task["id"], initial["result"])

                retried = manager.retry_import("owner-a", task["id"])
                self.assertEqual(retried["stage"], "cloud_subtitles")
                failed = self.wait_final(manager, "owner-a", task["id"])
                self.assertEqual(failed["status"], "completed_with_warning")
                self.assertEqual(failed["result"]["warnings"], [
                    other_warning, "msg_cloud_subtitle failed: S01E02 subtitle still unavailable",
                ])

                manager.retry_import("owner-a", task["id"])
                recovered = self.wait_final(manager, "owner-a", task["id"])
            finally:
                manager.stop()

        self.assertEqual(recovered["status"], "completed_with_warning")
        self.assertEqual(recovered["error"], other_warning)
        self.assertEqual(recovered["result"]["warnings"], [other_warning])
        self.assertEqual(recovered["msg_media_id"], initial["msg_media_id"])
        self.assertEqual(recovered["info_hash"], initial["info_hash"])
        self.assertEqual(recovered["result"]["task"]["msg_ingest_job_id"], job_id)
        self.assertEqual(recovered["result"]["task"]["msg_cloud_subtitle_status"], "success")
        self.assertEqual(recovered["result"]["task"]["msg_cloud_subtitle_items"], items(initial["msg_media_id"], "success"))
        self.assertEqual(len(service.submit_uris), 1)
        self.assertEqual(len(service.sync_input_tasks), 2)
        self.assertEqual(len(set(retry_keys)), 2)
        self.assertEqual(transport.request.call_count, 6)

    def test_upgrade_rejects_duplicate_that_belongs_to_another_media(self):
        duplicate = {
            "level": "weak",
            "reason": "mediastation_title",
            "source": "MediaStationGo",
            "title": "Other Sintel",
            "media_id": "media-other",
            "can_force": True,
        }
        service, store, manager, application = self.build_components(FakePipelineService(duplicate=duplicate))
        session_id, candidate_id, _ = self.search_candidate(application)
        payload = self.import_payload(session_id, candidate_id)
        payload["upgrade_media_id"] = "media-upgrade-target"
        payload["force_duplicate"] = True

        with self.assertRaises(ApiError) as raised:
            manager.create_import("owner-a", "wrong-upgrade-duplicate", payload)

        self.assertEqual(raised.exception.code, "duplicate_media")
        self.assertFalse(raised.exception.details["duplicate"]["can_force"])
        self.assertEqual(raised.exception.details["duplicate"]["media_id"], "media-other")
        self.assertEqual(service.submit_uris, [])

    def test_upgrade_allows_duplicate_episode_from_the_same_tv_work(self):
        duplicate = {
            "level": "weak",
            "reason": "mediastation_title",
            "source": "MediaStationGo",
            "title": "My Royal Enemy S01E01",
            "media_id": "episode-1",
            "can_force": True,
        }
        service, store, manager, application = self.build_components(
            FakePipelineService(duplicate=duplicate, upgrade_duplicate_match=True)
        )
        session_id, candidate_id, _ = self.search_candidate(
            application,
            query="My Royal Enemy",
            category="tv",
        )
        payload = self.import_payload(session_id, candidate_id, category="tv", target=target_for("tv"))
        payload["upgrade_media_id"] = "episode-7"

        task, created = manager.create_import("owner-a", "tv-series-upgrade", payload)

        self.assertTrue(created)
        self.assertEqual(task["status"], "queued")
        self.assertEqual(len(service.upgrade_duplicate_match_calls), 1)
        self.assertEqual(service.upgrade_duplicate_match_calls[0][1]["media_id"], "episode-1")
        self.assertEqual(service.upgrade_duplicate_match_calls[0][2], "tv")

    def test_tv_upgrade_replaces_only_the_dedicated_work_source(self):
        service, store, manager, application = self.build_components()
        session_id, candidate_id, _ = self.search_candidate(
            application,
            query="My Royal Enemy",
            category="tv",
        )
        payload = self.import_payload(session_id, candidate_id, category="tv", target=target_for("tv"))
        payload["upgrade_media_id"] = "episode-7"
        payload["keep_old_version"] = False

        task, _ = manager.create_import("owner-a", "tv-work-replace", payload)
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed")
        self.assertEqual(completed["result"]["upgrade_cleanup"]["removed"], 2)
        staging_path = category_to_openlist_path("tv").rstrip("/") + "/Upgrade-" + task["id"]
        self.assertEqual(
            service.upgrade_prepare_calls,
            [("tv", task["id"], "Upgrade Target")],
        )
        self.assertEqual(service.submit_target_folder_ids, ["upgrade-folder-" + task["id"]])
        self.assertEqual(service.sync_input_tasks[-1]["import_target_openlist_path"], staging_path)
        self.assertEqual(
            service.upgrade_remove_calls,
            [
                (
                    "episode-7",
                    completed["msg_media_id"],
                    target_for("tv"),
                    "work",
                    [staging_path],
                    "tv",
                )
            ],
        )

    def test_tv_upgrade_recovery_preserves_legacy_staging_purpose(self):
        service, store, manager, application = self.build_components()
        session_id, candidate_id, _ = self.search_candidate(
            application,
            query="My Royal Enemy",
            category="tv",
        )
        payload = self.import_payload(session_id, candidate_id, category="tv", target=target_for("tv"))
        payload["upgrade_media_id"] = "episode-7"
        task, _ = manager.create_import("owner-a", "tv-legacy-staging", payload)
        staging_path = category_to_openlist_path("tv").rstrip("/") + "/Legacy-" + task["id"]
        legacy_result = {
            "upgrade_staging": {
                "folder_id": "legacy-upgrade-folder",
                "openlist_path": staging_path,
                "folder_name": "Legacy-" + task["id"],
            }
        }
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute(
                "update internal_api_imports set result_json = ? where id = ?",
                (json.dumps(legacy_result), task["id"]),
            )
            conn.commit()
        finally:
            conn.close()

        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed")
        self.assertEqual(service.import_prepare_calls, [])
        self.assertEqual(service.submit_target_folder_ids, ["legacy-upgrade-folder"])
        self.assertEqual(service.sync_input_tasks[-1]["import_target_openlist_path"], staging_path)
        self.assertEqual(service.sync_input_tasks[-1]["import_target_purpose"], "upgrade")
        self.assertEqual(completed["result"]["import_target"]["purpose"], "upgrade")
        self.assertNotIn("upgrade_staging", completed["result"])

    def test_tv_upgrade_rejects_single_media_scope(self):
        service, store, manager, application = self.build_components()
        session_id, candidate_id, _ = self.search_candidate(application, query="Show", category="tv")
        payload = self.import_payload(session_id, candidate_id, category="tv", target=target_for("tv"))
        payload["upgrade_media_id"] = "episode-1"
        payload["upgrade_scope"] = "media"

        with self.assertRaises(ApiError) as raised:
            manager.create_import("owner-a", "tv-invalid-media-scope", payload)

        self.assertEqual(raised.exception.code, "invalid_upgrade_scope")
        self.assertEqual(service.submit_uris, [])

    def test_upgrade_rejects_invalid_target_before_duplicate_check(self):
        service, store, manager, application = self.build_components(
            FakePipelineService(upgrade_target_error="升级目标作品不属于当前媒体库")
        )
        session_id, candidate_id, _ = self.search_candidate(application)
        payload = self.import_payload(session_id, candidate_id)
        payload["upgrade_media_id"] = "media-invalid"

        with self.assertRaises(ApiError) as raised:
            manager.create_import("owner-a", "invalid-upgrade-target", payload)

        self.assertEqual(raised.exception.code, "invalid_upgrade_target")
        self.assertEqual(service.duplicate_calls, [])
        self.assertEqual(service.submit_uris, [])

    def test_running_tasks_are_recovered_to_queue(self):
        service, store, manager, application = self.build_components()
        session_id, candidate_id, _ = self.search_candidate(application)
        task, _ = manager.create_import("owner-a", "recover-key", self.import_payload(session_id, candidate_id))
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute(
                "update internal_api_imports set status = 'running', stage = 'scanning' where id = ?",
                (task["id"],),
            )
            conn.commit()
        finally:
            conn.close()

        self.assertEqual(store.recover_running_imports(), 1)
        recovered = manager.get_import("owner-a", task["id"])
        self.assertEqual((recovered["status"], recovered["stage"]), ("queued", "queued"))

    def test_download_recovery_reuses_info_hash_without_resubmit(self):
        service, store, manager, application = self.build_components()
        session_id, candidate_id, _ = self.search_candidate(application)
        task, _ = manager.create_import("owner-a", "download-recovery", self.import_payload(session_id, candidate_id))
        recovered_result = {
            "task": {"info_hash": "RECOVER-HASH", "status_name": "downloading", "percent_done": 30}
        }
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute(
                """
                update internal_api_imports
                set status = 'running', stage = 'waiting_download', result_json = ?, info_hash = ?
                where id = ?
                """,
                (json.dumps(recovered_result), "RECOVER-HASH", task["id"]),
            )
            conn.commit()
        finally:
            conn.close()

        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed")
        self.assertEqual(service.submit_uris, [])
        self.assertEqual(service.task_status_calls, [("movie", "RECOVER-HASH")])

    def test_msg_sync_recovery_reuses_progress_and_ingest_idempotency(self):
        service, store, manager, application = self.build_components()
        session_id, candidate_id, _ = self.search_candidate(application)
        task, _ = manager.create_import("owner-a", "msg-recovery", self.import_payload(session_id, candidate_id))
        recovered_task = {
            "info_hash": "SYNC-HASH",
            "status_name": "success",
            "msg_sync_status": "running",
            "msg_scan_status": "running",
            "msg_ingest_status": "running",
            "msg_ingest_job_id": "job-existing",
            "msg_ingest_idempotency_key": "media-pipeline:existing",
        }
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute(
                """
                update internal_api_imports
                set status = 'running', stage = 'scanning', result_json = ?, info_hash = ?
                where id = ?
                """,
                (json.dumps({"task": recovered_task}), "SYNC-HASH", task["id"]),
            )
            conn.commit()
        finally:
            conn.close()

        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed")
        self.assertEqual(service.submit_uris, [])
        self.assertEqual(service.task_status_calls, [])
        self.assertEqual(service.sync_input_tasks[0]["msg_ingest_job_id"], "job-existing")
        self.assertEqual(
            service.sync_input_tasks[0]["msg_ingest_idempotency_key"],
            "media-pipeline:existing",
        )

    def test_recovery_preserves_pending_cancel_and_cancels_original_task(self):
        service, store, manager, application = self.build_components()
        session_id, candidate_id, _ = self.search_candidate(application)
        task, _ = manager.create_import("owner-a", "cancel-recovery", self.import_payload(session_id, candidate_id))
        recovered_result = {
            "task": {"info_hash": "CANCEL-HASH", "status_name": "downloading", "percent_done": 20}
        }
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute(
                """
                update internal_api_imports
                set status = 'running', stage = 'waiting_download', result_json = ?,
                    info_hash = ?, cancel_requested = 1
                where id = ?
                """,
                (json.dumps(recovered_result), "CANCEL-HASH", task["id"]),
            )
            conn.commit()
        finally:
            conn.close()

        self.assertEqual(store.recover_running_imports(), 1)
        recovered = manager.get_import("owner-a", task["id"])
        self.assertTrue(recovered["cancel_requested"])
        manager.start()
        try:
            canceled = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(canceled["status"], "canceled")
        self.assertEqual(service.cancel_calls, [("movie", "CANCEL-HASH")])
        self.assertEqual(service.submit_uris, [])

    def test_queued_cancel_and_retry_remain_owner_scoped(self):
        service, store, manager, application = self.build_components()
        session_id, candidate_id, _ = self.search_candidate(application)
        task, _ = manager.create_import("owner-a", "cancel-key", self.import_payload(session_id, candidate_id))

        canceled = manager.cancel_import("owner-a", task["id"])
        self.assertEqual(canceled["status"], "canceled")
        retried = manager.retry_import("owner-a", task["id"])
        self.assertEqual(retried["status"], "queued")


class ImportResultSemanticsTest(InternalApiTestCase):
    def test_canceled_offline_task_finishes_import_as_canceled(self):
        service = FakePipelineService(download_delay=0.01)
        service, _store, manager, application = self.build_components(service)

        def canceled_status(category, info_hash):
            service.task_status_calls.append((category, info_hash))
            return {
                "info_hash": info_hash,
                "name": "120集全",
                "status_name": "cancelled",
                "percent_done": 0,
            }

        service.task_status = canceled_status
        session_id, candidate_id, _ = self.search_candidate(application)
        task, _ = manager.create_import(
            "owner-a", "canceled-offline-task", self.import_payload(session_id, candidate_id)
        )

        manager.start()
        try:
            canceled = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(canceled["status"], "canceled")
        self.assertEqual(canceled["stage"], "canceled")
        self.assertEqual(canceled["error"], "import task canceled")

    def test_media_id_with_subtitle_failure_is_completed_with_warning(self):
        service, store, manager, application = self.build_components(FakePipelineService(warning=True))
        session_id, candidate_id, _ = self.search_candidate(application)
        task, _ = manager.create_import("owner-a", "warning-key", self.import_payload(session_id, candidate_id))
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed_with_warning")
        self.assertTrue(completed["msg_media_id"])
        self.assertIn("subtitle_match failed", "; ".join(completed["result"]["warnings"]))

    def test_missing_media_id_is_failed_not_completed(self):
        service, store, manager, application = self.build_components(FakePipelineService(missing_media_id=True))
        session_id, candidate_id, _ = self.search_candidate(application)
        task, _ = manager.create_import("owner-a", "missing-media-key", self.import_payload(session_id, candidate_id))
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "failed")
        self.assertIsNone(completed["msg_media_id"])
        self.assertIn("without msg_media_id", completed["error"])

    def test_msg_sync_error_is_preserved_as_import_error(self):
        service, store, manager, application = self.build_components(
            FakePipelineService(sync_error="target OpenList scan failed")
        )
        session_id, candidate_id, _ = self.search_candidate(application)
        task, _ = manager.create_import(
            "owner-a", "sync-error-key", self.import_payload(session_id, candidate_id)
        )
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "failed")
        self.assertEqual(completed["error"], "target OpenList scan failed")


class SubscriptionFollowImportTest(InternalApiTestCase):
    def test_subscription_cloud_subtitle_warning_retries_after_verified_ingest(self):
        service, _store, manager, application = self.build_components()
        service.subscription_entries = [
            {"fid": "video-115", "fn": "Show.S01E115.mkv", "kind": "video", "episode": 115},
        ]
        sync = service.sync_completed_task
        media_id = "episode-115"

        def sync_with_batch(*args, **kwargs):
            synced = sync(*args, **kwargs)
            synced.update(
                msg_ingest_job_id="subscription-ingest",
                msg_cloud_subtitle_status="pending",
                msg_cloud_subtitle_items=[{"media_id": media_id, "status": "pending"}],
            )
            return synced

        def read_batch(job_id, retry_key=""):
            self.assertEqual(job_id, "subscription-ingest")
            status = "success" if retry_key else "failed"
            return {
                "msg_cloud_subtitle_status": status,
                "msg_cloud_subtitle_error": None if retry_key else "S01E115 subtitle download failed",
                "msg_cloud_subtitle_items": [{"media_id": media_id, "status": status}],
            }, retry_key

        service.sync_completed_task = sync_with_batch
        service.msg_ingest_cloud_subtitle_batch = mock.Mock(side_effect=read_batch)
        task, _ = manager.create_import("owner-a", "subscription-subtitle-warning", self.payload(application, service))
        manager.start()
        try:
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline:
                imported = manager.get_import("owner-a", task["id"])
                if imported["status"] == "completed_with_warning":
                    break
                time.sleep(0.01)
            self.assertEqual(imported["status"], "completed_with_warning")
            self.assertEqual(imported["result"]["warnings"], ["msg_cloud_subtitle failed: S01E115 subtitle download failed"])
            self.assertEqual(imported["result"]["subscription_follow"]["outcome"], "imported")
            retried = manager.retry_import("owner-a", task["id"])
            self.assertEqual(retried["stage"], "cloud_subtitles")
            recovered = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(recovered["status"], "completed")
        self.assertEqual(recovered["result"]["subscription_follow"], imported["result"]["subscription_follow"])
        self.assertEqual(len(service.submit_uris), 1)
        self.assertEqual(len(service.sync_input_tasks), 1)
        self.assertEqual(len(service.subscription_cleanup_calls), 1)
        self.assertEqual(service.msg_ingest_cloud_subtitle_batch.call_count, 2)

    def test_subscription_sync_serializes_same_root_but_allows_different_roots(self):
        for same_root in (True, False):
            with self.subTest(same_root=same_root):
                service = FakePipelineService(sync_delay=0.2)
                service, _store, manager, application = self.build_components(service, workers=2, owner_workers=2)
                service.subscription_entries = [
                    {"fid": "video-115", "fn": "Show.S01E115.mkv", "kind": "video", "episode": 115}
                ]
                tasks = []
                for index in range(2):
                    payload = self.payload(application, service)
                    payload["work_key"] = "series-%d" % index
                    payload["subscription_id"] = "subscription-%d" % index
                    payload["target_openlist_path"] = category_to_openlist_path("anime") + "/Show%d" % index
                    if not same_root:
                        payload["root_id"] = "root-%d" % index
                    task, _ = manager.create_import(
                        "owner-a", "root-sync-%s-%d" % (same_root, index), payload
                    )
                    tasks.append(task)
                manager.start()
                try:
                    completed = [self.wait_final(manager, "owner-a", task["id"]) for task in tasks]
                finally:
                    manager.stop()
                self.assertEqual([task["status"] for task in completed], ["completed", "completed"])
                self.assertEqual(service.max_active, 1 if same_root else 2)
                self.assertEqual(len(service.submit_uris), 2)

    def test_format_pair_completes_with_both_exact_media_identities(self):
        service, _store, manager, application = self.build_components()
        names = ["Show.2021.E115.2160p.H265.mkv", "Show.2021.E115.2160p.H265.mp4"]

        class FakeOpenList:
            def list_all(self, path, refresh=False):
                if not (service.subscription_staging or {}).get("claimed_at"):
                    return []
                return [{"path": path + "/" + name, "name": name, "is_dir": False} for name in names]

        service._build_openlist_client = lambda: FakeOpenList()
        service.inspect_subscription_staging = lambda category, staging, season, episode_hints=None, expected_episodes=None: PipelineBotService.inspect_subscription_staging(
            service, category, staging, season, episode_hints, expected_episodes
        )
        service.plan_subscription_promotion = lambda staging, selected, season: PipelineBotService.plan_subscription_promotion(service, staging, selected, season)
        task, _ = manager.create_import("owner-a", "format-pair", self.payload(application, service))
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()
        self.assertEqual(completed["status"], "completed", completed.get("error"))
        audit = completed["result"]["subscription_follow"]
        self.assertEqual(audit["format_variants"], {"115": names})
        self.assertEqual(audit["promotion"]["moved_names"], names)
        self.assertEqual(len(audit["target_media_identities"]), 2)
        self.assertEqual(audit["applied_media_identities"], audit["target_media_identities"])

    def test_direct_receive_does_not_scan_staging_before_115_success(self):
        service = FakePipelineService(download_delay=0.02)
        service, _store, manager, application = self.build_components(service)
        service.subscription_entries = [
            {"fid": "video-115", "fn": "凡人修仙传.S01E115.mkv", "kind": "video", "episode": 115}
        ]
        inspected = []
        original_inspect = service.inspect_subscription_staging

        def inspect_after_success(category, staging, season, episode_hints=None):
            inspected.append(dict(staging))
            return original_inspect(category, staging, season, episode_hints)

        service.inspect_subscription_staging = inspect_after_success
        task, _ = manager.create_import(
            "owner-a", "direct-receive-waits-for-115", self.payload(application, service)
        )
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed")
        self.assertGreaterEqual(len(inspected), 1)

    def test_episode_filename_parser_does_not_treat_resolution_as_episode(self):
        self.assertEqual(parse_follow_episode("凡人修仙传.S01E115.1080p.mkv", 1), 115)
        self.assertEqual(parse_follow_episode("第120集.mp4", 1), 120)
        self.assertIsNone(parse_follow_episode("凡人修仙传.1080p.mkv", 1))
        self.assertEqual(
            parse_follow_episode("[Hall_of_C] FanRenXiuXianZhuan_115_XHFC_39.mkv", 1, {115}),
            115,
        )
        self.assertEqual(parse_follow_episode("吞噬星空132.mp4", 1, {132}), 132)
        self.assertIsNone(parse_follow_episode("吞噬星空2132.mp4", 1, {132}))
        self.assertEqual(
            parse_follow_episode(
                "Tunshi Xingkong - 148 Final (2160p HQ) [AX-Corrected-v2].mkv", 1
            ),
            148,
        )
        self.assertEqual(
            parse_follow_episode(
                "Tunshi Xingkong - 148 Original (2160p) [AX-Corrected-v2].mkv", 1
            ),
            148,
        )
        self.assertEqual(
            parse_follow_episode("Tunshi Xingkong - 149 (2160p).mkv", 1),
            149,
        )
        self.assertEqual(
            parse_follow_episode("[tlh1138] Swallowed Star - Tunshi Xingkong - 150 (2160p).mkv", 1),
            150,
        )
        self.assertIsNone(parse_follow_episode("Tunshi Xingkong - 2020 Final.mkv", 1))
        self.assertIsNone(
            parse_follow_episode("[Hall_of_C] FanRenXiuXianZhuan_115_XHFC_39.mkv", 1, {114})
        )
        self.assertIsNone(
            parse_follow_episode("[Hall_of_C] FanRenXiuXianZhuan_115_XHFC_39.mkv", 1, {39, 115})
        )
        self.assertIsNone(parse_follow_episode("吞噬星空.S05E139.mkv", 1))
        self.assertEqual(
            parse_follow_episode(
                "吞噬星空.S05E139.mkv", 1, allow_season_mismatch=True
            ),
            139,
        )

    def test_unclaimed_direct_staging_retry_requires_resubmit(self):
        from pipeline.internal_api import subscription_retry_resubmit

        result = {
            "task": {"status_name": "success"},
            "subscription_follow": {
                "staging": {"receive_mode": "direct_task_directory"}
            },
        }
        request = {"subscription_follow": {"manual_replenish": True}}

        self.assertTrue(subscription_retry_resubmit(result, request))

    def test_cleaned_subscription_staging_retry_resubmits_even_with_msg_media_id(self):
        from pipeline.internal_api import subscription_retry_resubmit

        result = {
            "task": {"status_name": "success"},
            "subscription_follow": {
                "staging": {"receive_mode": "direct_task_directory"},
                "staging_cleaned_at": 123,
            },
        }
        request = {"subscription_follow": {"manual_replenish": False}}

        self.assertTrue(subscription_retry_resubmit(result, request, msg_media_id="media-176"))

    def test_manual_replenishment_uses_known_missing_episodes_as_filename_hints(self):
        service, _store, manager, application = self.build_components()
        session_id, candidate_id, _ = self.search_candidate(
            application,
            query="吞噬星空",
            category="anime",
        )
        payload = self.import_payload(
            session_id,
            candidate_id,
            category="anime",
            target=target_for("anime"),
        )
        payload.update(
            {
                "subscription_follow": True,
                "manual_replenish": True,
                "work_key": "series:4790edb7",
                "season": 1,
                "existing_episodes": [138, 140],
                "reserved_episodes": [],
                "target_openlist_path": "/115/动漫/吞噬星空/Season 1",
                "title_class": "unknown",
            }
        )
        service.subscription_entries = [
            {
                "fid": "video-139",
                "fn": "吞噬星空.Swallowed.Star.S05E139.mkv",
                "kind": "video",
                "episode": 139,
            }
        ]
        task, _ = manager.create_import("owner-a", "swallowed-star-139", payload)
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed")
        self.assertTrue(service.subscription_inspect_hints)
        self.assertTrue(all(139 in value for value in service.subscription_inspect_hints))
        self.assertEqual(completed["result"]["subscription_follow"]["selected_episodes"], [139])

    def test_subscription_follow_rejects_expected_episode_input(self):
        from pipeline.internal_api import ApiError, normalize_subscription_follow

        target = target_for("anime")
        payload = {
            "subscription_follow": True,
            "manual_replenish": True,
            "work_key": "series:4790edb7",
            "season": 1,
            "existing_episodes": [1, 2, 4],
            "reserved_episodes": [],
            "expected_episodes": [3],
            "target_openlist_path": "/115/动漫/吞噬星空/Season 1",
            "title_class": "unknown",
        }
        with self.assertRaises(ApiError) as raised:
            normalize_subscription_follow(payload, "anime", target, False, "")
        self.assertEqual(raised.exception.code, "invalid_expected_episodes")

    def test_automatic_subscription_uses_server_target_without_filename_parsing(self):
        from pipeline.internal_api import normalize_subscription_follow

        target = target_for("anime")
        payload = {
            "subscription_follow": True,
            "subscription_id": "subscription-swallowed-star",
            "work_key": "series:4790edb7",
            "season": 1,
            "existing_episodes": list(range(1, 150)),
            "reserved_episodes": [],
            "expected_episodes": [150],
            "target_openlist_path": "/115/动漫/吞噬星空/Season 1",
            "title_class": "single",
        }
        follow = normalize_subscription_follow(payload, "anime", target, False, "")
        self.assertEqual(follow["expected_episodes"], [150])

        classified = classify_115_resource_entries(
            [{"fid": "opaque", "fc": "1", "fn": "release-v2.mkv", "s": 2_000_000_000}],
            1,
            expected_episodes=follow["expected_episodes"],
        )
        self.assertEqual(classified["verified_episodes"], [150])
        self.assertEqual(classified["videos"][0]["episode"], 150)

    def test_automatic_subscription_rejects_multiple_videos_without_episode_labels(self):
        classified = classify_115_resource_entries(
            [
                {"fid": "main", "fc": "1", "fn": "main.mkv", "s": 2_000_000_000},
                {"fid": "sample", "fc": "1", "fn": "sample.mkv", "s": 100_000_000},
            ],
            1,
            expected_episodes=[150],
        )
        self.assertEqual(classified["verified_episodes"], [])
        self.assertEqual(classified["unknown_videos"], ["main.mkv", "sample.mkv"])

        ambiguous = classify_115_resource_entries(
            [
                {"fid": "first", "fc": "1", "fn": "first.mkv", "s": 2_000_000_000},
                {"fid": "second", "fc": "1", "fn": "second.mkv", "s": 1_900_000_000},
            ],
            1,
            expected_episodes=[150],
        )
        self.assertEqual(ambiguous["unknown_videos"], ["first.mkv", "second.mkv"])

    def test_multi_video_resource_extracts_episode_from_each_filename(self):
        self.assertEqual(parse_multi_video_episode("[GM-Team][吞噬星空][2021][167][1080P].mp4", 1), 167)
        self.assertEqual(parse_multi_video_episode("Tunshi Xingkong - 171 (2160p HQ).mkv", 1), 171)
        self.assertIsNone(parse_multi_video_episode("[GM-Team][吞噬星空][2021][1080P].mp4", 1))

        classified = classify_115_resource_entries(
            [
                {"fid": "167", "fc": "1", "fn": "[GM-Team][吞噬星空][2021][167][1080P].mp4"},
                {"fid": "168", "fc": "1", "fn": "[GM-Team][吞噬星空][2021][168][1080P].mp4"},
                {"fid": "169", "fc": "1", "fn": "[GM-Team][吞噬星空][2021][169][1080P].mp4"},
            ],
            1,
            expected_episodes=[167],
        )
        self.assertEqual(classified["verified_episodes"], [167, 168, 169])
        self.assertEqual(classified["ambiguous_videos"], [])

    def test_subscription_source_block_key_uses_115_share_code_and_subdirectory(self):
        self.assertEqual(
            subscription_source_block_key("https://115.com/s/swhsc313zrk?password=first"),
            subscription_source_block_key("https://115.com/s/swhsc313zrk?password=second"),
        )

    def test_subscription_source_block_key_normalizes_magnet_trackers(self):
        first = "magnet:?xt=urn:btih:ABCDEF&tr=https%3A%2F%2Ftracker-one.invalid"
        second = "magnet:?tr=https%3A%2F%2Ftracker-two.invalid&xt=urn:btih:abcdef"

        self.assertEqual(subscription_source_block_key(first), subscription_source_block_key(second))

    def test_subscription_source_block_key_ignores_prowlarr_download_token(self):
        first = "prowlarr-download://14?link=first-token&file=%E9%81%AE%E5%A4%A9.176.2160p"
        second = "prowlarr-download://14?link=rotated-token&file=%E9%81%AE%E5%A4%A9.176.2160p"

        self.assertEqual(subscription_source_block_key(first), subscription_source_block_key(second))

    def test_subscription_offline_wait_uses_the_shared_115_auto_cancel_timeout(self):
        from pipeline.internal_api import subscription_offline_wait_timed_out
        from pipeline.task_state import ACTIVE_115_TIMEOUT_SECONDS

        audit = {"offline_started_at": 100}
        self.assertFalse(subscription_offline_wait_timed_out(audit, now=99 + ACTIVE_115_TIMEOUT_SECONDS))
        self.assertTrue(subscription_offline_wait_timed_out(audit, now=100 + ACTIVE_115_TIMEOUT_SECONDS))

    def test_subscription_offline_timeout_is_canceled_after_cancel_response_reports_success(self):
        service = FakePipelineService(download_delay=0.01)
        service, store, manager, application = self.build_components(service)

        def cancel_reports_success(category, info_hash):
            service.cancel_calls.append((category, info_hash))
            return {"info_hash": info_hash, "status_name": "success"}

        service.cancel_task = cancel_reports_success
        task, _ = manager.create_import(
            "owner-a", "fanren-offline-timeout", self.payload(application, service)
        )

        with mock.patch("pipeline.internal_api.subscription_offline_wait_timed_out", return_value=True):
            manager.start()
            try:
                canceled = self.wait_final(manager, "owner-a", task["id"])
            finally:
                manager.stop()

        self.assertEqual(canceled["status"], "canceled")
        self.assertEqual(canceled["stage"], "canceled")
        self.assertEqual(canceled["error"], "import task canceled")
        self.assertEqual(service.cancel_calls, [("anime", "HASH001")])
        self.assertEqual(store.get_subscription_source_block(subscription_source_block_key(
            canceled["request"]["candidate"]["download_uri"]
        ))["reason"], "offline_failed")

    def test_subscription_search_excludes_blocked_source_and_returns_an_alternative(self):
        service, store, _manager, application = self.build_components()
        blocked_uri = "magnet:?xt=urn:btih:BLOCKED"
        alternative_uri = "magnet:?xt=urn:btih:ALTERNATIVE"
        requested_limits = []

        def search(_query, _category, limit=20):
            requested_limits.append(limit)
            return ResultList(
                [
                    {"title": "已拉黑资源", "download_uri": blocked_uri, "rank": 1},
                    {"title": "可用单集", "download_uri": alternative_uri, "rank": 2},
                ],
                metadata={"provider_total": 2},
            )

        service.search = search
        store.block_subscription_source(
            subscription_source_block_key(blocked_uri),
            reason="offline_failed",
            origin_import_id="failed-import",
        )

        response = application.search(
            {
                "owner_id": "owner-a",
                "query": "凡人修仙传 115",
                "category": "anime",
                "source": "default",
                "limit": 1,
                "subscription_follow": True,
            }
        )

        self.assertEqual(requested_limits, [200])
        self.assertEqual([item["title"] for item in response["items"]], ["可用单集"])
        self.assertEqual(response["metadata"]["blocked_count"], 1)
        self.assertEqual(response["metadata"]["provider_total"], 2)

    def test_subscription_search_ignores_legacy_non_source_failure_blocks(self):
        service, store, _manager, application = self.build_components()
        layout_uri = "magnet:?xt=urn:btih:LAYOUT"
        no_new_uri = "magnet:?xt=urn:btih:NONEW"

        service.search = lambda _query, _category, limit=20: ResultList(
            [
                {"title": "布局已修复资源", "download_uri": layout_uri, "rank": 1},
                {"title": "无新增记录资源", "download_uri": no_new_uri, "rank": 2},
            ]
        )
        store.block_subscription_source(
            subscription_source_block_key(layout_uri),
            reason="invalid_episode_layout",
            origin_import_id="old-layout",
        )
        store.block_subscription_source(
            subscription_source_block_key(no_new_uri),
            reason="no_new_episodes",
            origin_import_id="old-no-new",
        )

        response = application.search(
            {
                "owner_id": "owner-a",
                "query": "吞噬星空 148",
                "category": "anime",
                "source": "default",
                "limit": 20,
                "subscription_follow": True,
            }
        )

        self.assertEqual(
            [item["title"] for item in response["items"]],
            ["布局已修复资源", "无新增记录资源"],
        )
        self.assertEqual(response["metadata"]["blocked_count"], 0)

    def payload(self, application, service, existing=None, reserved=None):
        session_id, candidate_id, _ = self.search_candidate(
            application,
            query="凡人修仙传 更新至120集",
            category="anime",
        )
        payload = self.import_payload(
            session_id,
            candidate_id,
            category="anime",
            target=target_for("anime"),
        )
        payload.update(
            {
                "subscription_follow": True,
                "subscription_id": "subscription-fanren",
                "work_key": "凡人修仙传",
                "season": 1,
                "existing_episodes": list(existing if existing is not None else range(1, 115)),
                "reserved_episodes": list(reserved or []),
                "target_openlist_path": category_to_openlist_path("anime").rstrip("/")
                + "/凡人修仙传 (2020)/Season 1",
                "title_class": "cumulative_pack",
            }
        )
        return payload

    def test_cumulative_pack_moves_only_missing_episodes_and_cleans_after_verification(self):
        service, store, manager, application = self.build_components()
        service.subscription_entries = [
            {"fid": "video-%03d" % episode, "fn": "凡人修仙传.S01E%03d.mkv" % episode, "kind": "video", "episode": episode}
            for episode in range(1, 121)
        ] + [
            {"fid": "subtitle-115", "fn": "凡人修仙传.S01E115.zh-CN.srt", "kind": "sidecar", "sidecar_episode": 115}
        ]
        payload = self.payload(application, service)
        task, _ = manager.create_import("owner-a", "fanren-cumulative", payload)

        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed")
        audit = completed["result"]["subscription_follow"]
        self.assertEqual(audit["selected_episodes"], [115, 116, 117, 118, 119, 120])
        self.assertEqual(audit["moved_episodes"], [115, 116, 117, 118, 119, 120])
        self.assertEqual(audit["scan_added"], 6)
        self.assertEqual(audit["outcome"], "imported")
        self.assertEqual(service.last_submit_target_folder_id, "temporary-root-cid")
        self.assertEqual(len(service.subscription_claim_calls), 1)
        self.assertEqual(len(service.subscription_cleanup_calls), 1)
        self.assertEqual(service.subscription_cleanup_calls[0][0], "anime")
        self.assertEqual(service.subscription_cleanup_calls[0][1]["openlist_path"], audit["staging"]["openlist_path"])
        self.assertEqual(service.duplicate_calls, [])

    def test_subscription_scrape_failure_is_completed_with_warning_after_verified_ingest(self):
        for scrape_status in ("failed", "running"):
            with self.subTest(scrape_status=scrape_status):
                service, _store, manager, application = self.build_components()
                service.subscription_entries = [
                    {"fid": "video-115", "fn": "凡人修仙传.S01E115.mkv", "kind": "video", "episode": 115}
                ]
                original_sync = service.sync_completed_task
                scrape_error = "路径缺少明确季集号"

                def sync_with_scrape_failure(*args, **kwargs):
                    synced = original_sync(*args, **kwargs)
                    synced.update(
                        {"msg_sync_status": "failed", "msg_scrape_status": scrape_status, "msg_error": scrape_error}
                    )
                    return synced

                service.sync_completed_task = sync_with_scrape_failure
                task, _ = manager.create_import(
                    "owner-a", "fanren-scrape-failed-" + scrape_status, self.payload(application, service)
                )
                manager.start()
                try:
                    completed = self.wait_final(manager, "owner-a", task["id"])
                finally:
                    manager.stop()

                self.assertEqual(completed["status"], "completed_with_warning")
                self.assertIn(scrape_error, completed["error"])
                self.assertIn("MSG error: " + scrape_error, completed["result"]["warnings"])
                self.assertEqual(completed["result"]["task"]["msg_scrape_status"], scrape_status)
                self.assertEqual(completed["result"]["subscription_follow"]["outcome"], "imported")
                self.assertEqual(len(service.subscription_cleanup_calls), 1)
                self.assertEqual(len(service.submit_uris), 1)

                service.sync_completed_task = original_sync
                manager.retry_import("owner-a", task["id"])
                manager.start()
                try:
                    retried = self.wait_final(manager, "owner-a", task["id"])
                finally:
                    manager.stop()

                self.assertEqual(retried["status"], "completed")
                self.assertIsNone(retried["error"])
                self.assertNotIn("warnings", retried["result"])
                self.assertNotIn("warning_stage", retried["result"])
                self.assertEqual(retried["result"]["task"]["msg_scrape_status"], "success")
                self.assertEqual(len(service.subscription_cleanup_calls), 1)
                self.assertEqual(len(service.submit_uris), 1)

    def test_subscription_promotion_retries_once_after_scan_visibility_race(self):
        service, _store, manager, application = self.build_components()
        service.subscription_entries = [
            {"fid": "video-115", "fn": "凡人修仙传.S01E115.mkv", "kind": "video", "episode": 115}
        ]
        original_sync = service.sync_completed_task
        sync_calls = []

        def sync_with_stale_first_scan(*args, **kwargs):
            sync_calls.append(True)
            synced = original_sync(*args, **kwargs)
            synced["msg_ingest_scan_added"] = 0 if len(sync_calls) == 1 else 1
            return synced

        service.sync_completed_task = sync_with_stale_first_scan
        verify_calls = []

        def verify_after_visibility_delay(*args, **kwargs):
            verify_calls.append(True)
            if len(verify_calls) == 1:
                return {"verified_episodes": [], "missing_episodes": [115], "duplicate_episodes": {}}
            return {"verified_episodes": [115], "missing_episodes": [], "duplicate_episodes": {}}

        service.verify_subscription_msg_episodes = verify_after_visibility_delay
        manager._wait_or_stop = lambda _delay=None: None
        task, _ = manager.create_import(
            "owner-a", "fanren-scan-visibility-race", self.payload(application, service)
        )

        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed")
        audit = completed["result"]["subscription_follow"]
        self.assertEqual(audit["scan_visibility_retry_count"], 1)
        self.assertEqual(audit["scan_added"], 1)
        self.assertEqual(len(sync_calls), 2)
        self.assertEqual(len(verify_calls), 2)
        self.assertEqual(len(service.submit_uris), 1)

    def test_subscription_cleanup_warning_retries_only_cleanup(self):
        service, store, manager, application = self.build_components()
        service.subscription_entries = [
            {"fid": "video-115", "fn": "Show.S01E115.mkv", "kind": "video", "episode": 115}
        ]
        service.subscription_cleanup_error = RuntimeError("permission denied")
        task, _ = manager.create_import("owner-a", "cleanup-warning-retry", self.payload(application, service))
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()
        self.assertEqual(completed["status"], "completed_with_warning", completed.get("error"))
        self.assertEqual(completed["result"]["subscription_follow"]["outcome"], "imported")
        self.assertEqual(completed["result"]["warning_stage"], "cleanup")
        self.assertEqual(completed["result"]["warnings"], ["subscription staging cleanup failed: permission denied"])
        self.assertEqual(completed["result"]["subscription_follow"]["attempts"][-1]["warnings"], completed["result"]["warnings"])
        calls_before = len(service.sync_input_tasks)
        service.subscription_cleanup_error = None
        store.block_subscription_source(
            subscription_source_block_key(completed["request"]["candidate"]["download_uri"]),
            reason="offline_failed", origin_import_id="later-failed-source",
        )
        manager.retry_import("owner-a", task["id"])
        manager.start()
        try:
            recovered = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()
        self.assertEqual(recovered["status"], "completed", recovered.get("error"))
        self.assertEqual(len(service.sync_input_tasks), calls_before)
        self.assertEqual(len(service.submit_uris), 1)
        self.assertEqual(len(service.subscription_cleanup_calls), 2)
        self.assertNotIn("warnings", recovered["result"])
        self.assertEqual(recovered["result"]["subscription_follow"]["attempts"][-2]["warnings"], completed["result"]["warnings"])

    def test_subscription_scrape_retry_keeps_successful_ingest_receipt(self):
        service, _store, manager, application = self.build_components()
        service.subscription_entries = [
            {"fid": "video-115", "fn": "Show.S01E115.mkv", "kind": "video", "episode": 115}
        ]
        original_sync = service.sync_completed_task

        def scrape_failure(*args, **kwargs):
            result = original_sync(*args, **kwargs)
            result.update({"msg_sync_status": "failed", "msg_scrape_status": "failed",
                           "msg_error": "metadata unavailable", "msg_ingest_status": "completed",
                           "msg_ingest_job_id": "successful-ingest-id"})
            return result

        service.sync_completed_task = scrape_failure
        task, _ = manager.create_import("owner-a", "scrape-receipt-retry", self.payload(application, service))
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()
        self.assertEqual(completed["status"], "completed_with_warning")
        service.sync_completed_task = original_sync
        manager.retry_import("owner-a", task["id"])
        manager.start()
        try:
            recovered = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()
        self.assertEqual(recovered["status"], "completed", recovered.get("error"))
        retry_input = service.sync_input_tasks[-1]
        self.assertEqual(retry_input["msg_scan_status"], "success")
        self.assertEqual(retry_input["msg_ingest_status"], "completed")
        self.assertEqual(retry_input["msg_ingest_job_id"], "successful-ingest-id")
        self.assertEqual(len(service.submit_uris), 1)
        self.assertEqual(len(service.subscription_cleanup_calls), 1)

    def test_subscription_identity_receipt_allows_existing_media_update(self):
        service, _store, manager, application = self.build_components()
        service.subscription_entries = [
            {"fid": "video-115", "fn": "115.2160p.mkv", "kind": "video", "episode": 115}
        ]
        original_sync = service.sync_completed_task
        sync_calls = []

        def sync_as_existing_media_update(*args, **kwargs):
            sync_calls.append(True)
            synced = original_sync(*args, **kwargs)
            synced["msg_ingest_scan_added"] = 0
            synced["msg_ingest_scan_updated"] = 1
            return synced

        service.sync_completed_task = sync_as_existing_media_update
        task, _ = manager.create_import(
            "owner-a", "fanren-existing-media-update", self.payload(application, service)
        )

        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed")
        audit = completed["result"]["subscription_follow"]
        self.assertEqual(audit["scan_added"], 0)
        self.assertEqual(audit["applied_media_identities"], audit["target_media_identities"])
        self.assertEqual(len(sync_calls), 1)
        self.assertEqual(len(service.subscription_cleanup_calls), 1)

    def test_direct_subscription_receive_submits_to_the_task_directory(self):
        service, _store, manager, application = self.build_components()
        service.subscription_entries = [
            {"fid": "video-115", "fn": "凡人修仙传.S01E115.mkv", "kind": "video", "episode": 115}
        ]
        original_prepare = service.prepare_subscription_staging

        def prepare_direct(category, import_id, work_key):
            staging = original_prepare(category, import_id, work_key)
            staging.update({"receive_mode": "direct_task_directory", "receive_folder_id": "task-folder-cid"})
            return staging

        service.prepare_subscription_staging = prepare_direct
        task, _ = manager.create_import("owner-a", "fanren-direct-receive", self.payload(application, service))

        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed")
        self.assertEqual(service.submit_target_folder_ids, ["task-folder-cid"])
        self.assertEqual(completed["result"]["subscription_follow"]["staging"]["receive_mode"], "direct_task_directory")

    def test_running_subscription_cancel_cleans_staging(self):
        service, store, manager, application = self.build_components()
        task, _ = manager.create_import(
            "owner-a",
            "fanren-running-cancel",
            self.payload(application, service),
        )
        staging = service.prepare_subscription_staging("anime", task["id"], "凡人修仙传")
        recovered_result = {
            "task": {
                "info_hash": "CANCEL-SUBSCRIPTION-HASH",
                "status_name": "downloading",
                "percent_done": 20,
            },
            "subscription_follow": {"staging": staging},
        }
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute(
                """
                update internal_api_imports
                set status = 'running', stage = 'waiting_download', result_json = ?,
                    info_hash = ?, cancel_requested = 1
                where id = ?
                """,
                (
                    json.dumps(recovered_result),
                    "CANCEL-SUBSCRIPTION-HASH",
                    task["id"],
                ),
            )
            conn.commit()
        finally:
            conn.close()

        self.assertEqual(store.recover_running_imports(), 1)
        manager.start()
        try:
            canceled = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(canceled["status"], "canceled")
        self.assertEqual(service.cancel_calls, [("anime", "CANCEL-SUBSCRIPTION-HASH")])
        self.assertEqual(len(service.subscription_cleanup_calls), 1)
        cleanup = canceled["result"]["subscription_follow"]["staging_cleanup"]
        self.assertEqual(cleanup["status"], "cleaned")
        self.assertEqual(cleanup["reason"], "task_canceled")

    def test_single_episode_without_actual_episode_marker_is_rejected(self):
        service, _store, manager, application = self.build_components()
        service.subscription_entries = [
            {"fid": "video-115", "fn": "show_115_release.mkv", "kind": "video"}
        ]
        payload = self.payload(application, service)
        payload["title_class"] = "single"
        task, _ = manager.create_import("owner-a", "fanren-single", payload)

        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "failed")
        self.assertTrue(service.subscription_inspect_hints)
        self.assertTrue(all(value == [] for value in service.subscription_inspect_hints))
        self.assertIn("unrecognized video names", completed["error"])

    def test_no_new_episodes_cleans_staging_without_blocking_source(self):
        service, store, manager, application = self.build_components()
        service.subscription_entries = [
            {"fid": "video-%03d" % episode, "fn": "凡人修仙传.S01E%03d.mkv" % episode, "kind": "video", "episode": episode}
            for episode in range(1, 115)
        ]
        payload = self.payload(application, service)
        task, _ = manager.create_import("owner-a", "fanren-no-new", payload)
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "failed")
        audit = completed["result"]["subscription_follow"]
        self.assertEqual(audit["outcome"], "no_new_episodes")
        self.assertIsInstance(audit["staging_cleaned_at"], int)
        self.assertEqual(len(service.subscription_cleanup_calls), 1)
        self.assertEqual(service.subscription_cleanup_calls[0][0], "anime")
        self.assertEqual(service.subscription_cleanup_calls[0][1]["openlist_path"], audit["staging"]["openlist_path"])
        source_key = subscription_source_block_key(completed["request"]["candidate"]["download_uri"])
        self.assertIsNone(store.get_subscription_source_block(source_key))
        self.assertEqual(manager.retry_import("owner-a", completed["id"])["status"], "queued")

    def test_manual_replenish_no_new_episodes_completes_without_blocking_source(self):
        service, store, manager, application = self.build_components()
        service.subscription_entries = [
            {"fid": "video-%03d" % episode, "fn": "凡人修仙传.S01E%03d.mkv" % episode, "kind": "video", "episode": episode}
            for episode in range(1, 115)
        ]
        payload = self.payload(application, service)
        payload["manual_replenish"] = True
        payload.pop("subscription_id")
        task, _ = manager.create_import("owner-a", "fanren-manual-no-new", payload)
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed")
        self.assertIsNone(completed["msg_media_id"])
        audit = completed["result"]["subscription_follow"]
        self.assertTrue(audit["manual_replenish"])
        self.assertEqual(audit["outcome"], "no_new_episodes")
        self.assertIsInstance(audit["staging_cleaned_at"], int)
        self.assertEqual(len(service.subscription_cleanup_calls), 1)
        source_key = subscription_source_block_key(completed["request"]["candidate"]["download_uri"])
        self.assertIsNone(store.get_subscription_source_block(source_key))

        next_task, created = manager.create_import(
            "owner-a", "fanren-manual-no-new-second", payload
        )
        self.assertTrue(created)
        self.assertEqual(next_task["status"], "queued")

    def test_no_new_episodes_does_not_block_source_when_staging_cleanup_fails(self):
        service, store, manager, application = self.build_components()
        service.subscription_entries = [
            {"fid": "video-%03d" % episode, "fn": "凡人修仙传.S01E%03d.mkv", "kind": "video", "episode": episode}
            for episode in range(1, 115)
        ]
        service.subscription_cleanup_error = RuntimeError("OpenList cleanup failed")
        payload = self.payload(application, service)
        task, _ = manager.create_import("owner-a", "fanren-no-new-cleanup-fails", payload)
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "failed")
        audit = completed["result"]["subscription_follow"]
        self.assertEqual(audit["outcome"], "no_new_episodes")
        self.assertNotIn("staging_cleaned_at", audit)
        self.assertEqual(len(service.subscription_cleanup_calls), 1)
        source_key = subscription_source_block_key(completed["request"]["candidate"]["download_uri"])
        self.assertIsNone(store.get_subscription_source_block(source_key))
        self.assertEqual(manager.retry_import("owner-a", completed["id"])["status"], "queued")

    def test_expired_share_cleans_staging_and_blocks_the_source(self):
        service, store, manager, application = self.build_components()
        service.submit_error = RuntimeError("115 share receive failed: 链接已过期")
        payload = self.payload(application, service)
        task, _ = manager.create_import("owner-a", "fanren-expired-share", payload)
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "failed")
        audit = completed["result"]["subscription_follow"]
        self.assertEqual(audit["outcome"], "source_unavailable")
        self.assertIsInstance(audit["staging_cleaned_at"], int)
        self.assertEqual(len(service.subscription_cleanup_calls), 1)
        source_key = subscription_source_block_key(completed["request"]["candidate"]["download_uri"])
        block = store.get_subscription_source_block(source_key)
        self.assertEqual(block["reason"], "share_expired")

    def test_transient_share_failure_cleans_empty_staging_without_blocking_source(self):
        service, store, manager, application = self.build_components()
        service.submit_error = RuntimeError("115 share receive failed: connection timed out")
        payload = self.payload(application, service)
        task, _ = manager.create_import("owner-a", "fanren-transient-share", payload)
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "failed")
        source_key = subscription_source_block_key(completed["request"]["candidate"]["download_uri"])
        self.assertIsNone(store.get_subscription_source_block(source_key))
        self.assertEqual(len(service.subscription_cleanup_calls), 1)
        cleanup = completed["result"]["subscription_follow"]["staging_cleanup"]
        self.assertEqual(cleanup["status"], "cleaned")
        self.assertEqual(cleanup["reason"], "empty_failed_staging")

    def test_terminal_cleanup_failure_is_recorded_without_replacing_import_error(self):
        service, _store, manager, application = self.build_components()
        service.submit_error = RuntimeError("115 share receive failed: connection timed out")
        service.subscription_cleanup_error = RuntimeError("OpenList cleanup failed: permission denied")
        task, _ = manager.create_import(
            "owner-a",
            "fanren-terminal-cleanup-failure",
            self.payload(application, service),
        )
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "failed")
        self.assertEqual(completed["error"], "115 share receive failed: connection timed out")
        cleanup = completed["result"]["subscription_follow"]["staging_cleanup"]
        self.assertEqual(cleanup["status"], "failed")
        self.assertEqual(cleanup["reason"], "terminal_failed_cleanup")
        self.assertEqual(cleanup["error"], "OpenList cleanup failed: permission denied")

    def test_failed_offline_task_stops_without_blocking_without_failure_evidence(self):
        service = FakePipelineService(download_delay=0.01)
        service, store, manager, application = self.build_components(service)

        def failed_status(category, info_hash):
            service.task_status_calls.append((category, info_hash))
            return {
                "info_hash": info_hash,
                "name": "凡人修仙传.115",
                "status_name": "failed",
                "percent_done": 0,
            }

        service.task_status = failed_status
        payload = self.payload(application, service)
        task, _ = manager.create_import("owner-a", "fanren-offline-failed", payload)
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "failed")
        audit = completed["result"]["subscription_follow"]
        self.assertEqual(audit["outcome"], "failed")
        self.assertEqual(len(service.subscription_cleanup_calls), 1)
        source_key = subscription_source_block_key(completed["request"]["candidate"]["download_uri"])
        self.assertIsNone(store.get_subscription_source_block(source_key))

    def test_failed_offline_task_with_explicit_invalid_resource_evidence_blocks_source(self):
        service = FakePipelineService(download_delay=0.01)
        service, store, manager, application = self.build_components(service)

        def failed_status(_category, info_hash):
            return {
                "info_hash": info_hash,
                "name": "凡人修仙传.115",
                "status_name": "failed",
                "message": "资源不存在",
                "percent_done": 0,
            }

        service.task_status = failed_status
        task, _ = manager.create_import("owner-a", "fanren-offline-invalid-resource", self.payload(application, service))
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "failed")
        source_key = subscription_source_block_key(completed["request"]["candidate"]["download_uri"])
        self.assertEqual(store.get_subscription_source_block(source_key)["reason"], "offline_failed")

    def test_offline_status_network_failure_cleans_empty_staging_without_blocking(self):
        service = FakePipelineService(download_delay=0.01)
        service, store, manager, application = self.build_components(service)

        def failed_status(_category, _info_hash):
            raise RuntimeError("115 offline task list failed: connection timed out")

        service.task_status = failed_status
        payload = self.payload(application, service)
        task, _ = manager.create_import("owner-a", "fanren-offline-network", payload)
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "failed")
        source_key = subscription_source_block_key(completed["request"]["candidate"]["download_uri"])
        self.assertIsNone(store.get_subscription_source_block(source_key))
        self.assertEqual(len(service.subscription_cleanup_calls), 1)
        cleanup = completed["result"]["subscription_follow"]["staging_cleanup"]
        self.assertEqual(cleanup["status"], "cleaned")
        self.assertEqual(cleanup["reason"], "empty_failed_staging")

    def test_transient_failure_retains_nonempty_staging_before_promotion(self):
        service, _store, manager, application = self.build_components()
        service.subscription_entries = [
            {"fid": "video-115", "fn": "凡人修仙传.S01E115.mkv", "kind": "video", "episode": 115}
        ]

        def fail_inspection(_category, _staging, _season, _episode_hints=None):
            raise RuntimeError("OpenList staging list failed: connection timed out")

        service.inspect_subscription_staging = fail_inspection
        task, _ = manager.create_import(
            "owner-a",
            "fanren-retain-before-promotion",
            self.payload(application, service),
        )
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "failed")
        self.assertEqual(service.subscription_cleanup_calls, [])
        cleanup = completed["result"]["subscription_follow"]["staging_cleanup"]
        self.assertEqual(cleanup["status"], "retained")
        self.assertEqual(cleanup["reason"], "retryable_content_before_promotion")
        self.assertEqual(cleanup["entry_count"], 1)

    def test_unknown_video_is_rejected_cleaned_without_source_block(self):
        service, store, manager, application = self.build_components()
        service.subscription_entries = [{"fid": "unknown", "fn": "final-video.mkv", "kind": "video"}]
        payload = self.payload(application, service)
        task, _ = manager.create_import("owner-a", "fanren-unknown", payload)
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "failed")
        self.assertEqual(completed["result"]["subscription_follow"]["outcome"], "rejected")
        self.assertEqual(len(service.subscription_cleanup_calls), 1)
        source_key = subscription_source_block_key(completed["request"]["candidate"]["download_uri"])
        self.assertIsNone(store.get_subscription_source_block(source_key))

    def test_unknown_video_is_ignored_when_known_missing_episode_is_selected(self):
        service, store, manager, application = self.build_components()
        service.subscription_entries = [
            {"fid": "video-115", "fn": "凡人修仙传.S01E115.mkv", "kind": "video", "episode": 115},
            {"fid": "advertisement", "fn": "更多高清剧集请访问发布站.mkv", "kind": "video"},
        ]
        payload = self.payload(
            application,
            service,
            existing=list(range(1, 115)) + [116],
        )
        payload["manual_replenish"] = True
        payload.pop("subscription_id")
        task, _ = manager.create_import("owner-a", "fanren-known-with-advertisement", payload)
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed")
        audit = completed["result"]["subscription_follow"]
        self.assertEqual(audit["selected_episodes"], [115])
        self.assertEqual(audit["moved_episodes"], [115])
        self.assertEqual(audit["unknown_videos"], ["更多高清剧集请访问发布站.mkv"])
        self.assertEqual(audit["ignored_unknown_videos"], ["更多高清剧集请访问发布站.mkv"])
        self.assertEqual(len(service.subscription_cleanup_calls), 1)
        source_key = subscription_source_block_key(completed["request"]["candidate"]["download_uri"])
        self.assertIsNone(store.get_subscription_source_block(source_key))

    def test_retry_reuses_import_record_and_resubmits_after_staging_cleanup(self):
        service, _store, manager, application = self.build_components()
        service.subscription_entries = [{"fid": "unknown", "fn": "final-video.mkv", "kind": "video"}]
        payload = self.payload(
            application,
            service,
            existing=list(range(1, 115)) + [116],
        )
        payload["manual_replenish"] = True
        payload.pop("subscription_id")
        task, _ = manager.create_import("owner-a", "fanren-retry-cleaned-staging", payload)
        manager.start()
        try:
            failed = self.wait_final(manager, "owner-a", task["id"])
            service.subscription_stagings.pop(task["id"], None)
            service.subscription_staging = None
            service.subscription_entries = [
                {"fid": "video-115", "fn": "凡人修仙传.S01E115.mkv", "kind": "video", "episode": 115}
            ]
            retried = manager.retry_import("owner-a", failed["id"])
            completed = self.wait_final(manager, "owner-a", failed["id"])
        finally:
            manager.stop()

        self.assertEqual(retried["id"], failed["id"])
        self.assertEqual(completed["id"], failed["id"])
        self.assertEqual(completed["status"], "completed")
        self.assertEqual(service.reset_resubmit_calls, [("anime", "HASH001")])
        self.assertEqual(len(service.submit_uris), 2)
        self.assertEqual(service.submit_uris[0], service.submit_uris[1])
        self.assertEqual(completed["info_hash"], "HASH002")

    def test_duplicate_episode_videos_are_rejected_cleaned_without_source_block(self):
        service, store, manager, application = self.build_components()
        service.subscription_entries = [
            {"fid": "video-a", "fn": "凡人修仙传.S01E115.1080p.mkv", "kind": "video", "episode": 115},
            {"fid": "video-b", "fn": "凡人修仙传.S01E115.2160p.mkv", "kind": "video", "episode": 115},
        ]
        payload = self.payload(application, service)
        task, _ = manager.create_import("owner-a", "fanren-duplicate-episode", payload)
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "failed")
        self.assertEqual(completed["result"]["subscription_follow"]["outcome"], "rejected")
        self.assertEqual(len(service.subscription_cleanup_calls), 1)
        source_key = subscription_source_block_key(completed["request"]["candidate"]["download_uri"])
        self.assertIsNone(store.get_subscription_source_block(source_key))

    def test_scan_mismatch_cleans_promoted_staging_and_retries_from_scan(self):
        service, store, manager, application = self.build_components()
        service.subscription_entries = [
            {"fid": "video-115", "fn": "凡人修仙传.S01E115.mkv", "kind": "video", "episode": 115}
        ]
        service.subscription_verify_result = {
            "verified_episodes": [],
            "missing_episodes": [115],
            "duplicate_episodes": {},
        }
        payload = self.payload(application, service)
        task, _ = manager.create_import("owner-a", "fanren-scan-mismatch", payload)
        manager.start()
        try:
            failed = self.wait_final(manager, "owner-a", task["id"])
            failed_cleanup = failed["result"]["subscription_follow"]["staging_cleanup"]
            service.subscription_verify_result = None
            retried = manager.retry_import("owner-a", failed["id"])
            completed = self.wait_final(manager, "owner-a", failed["id"])
        finally:
            manager.stop()

        self.assertEqual(failed["status"], "failed")
        self.assertEqual(failed_cleanup["status"], "cleaned")
        self.assertEqual(failed_cleanup["reason"], "promoted_files_no_longer_need_staging")
        self.assertEqual(retried["id"], failed["id"])
        self.assertEqual(completed["status"], "completed")
        self.assertEqual(len(service.submit_uris), 1)
        self.assertEqual(service.sync_input_tasks[-1]["subscription_target_season"], 1)
        self.assertEqual(
            service.sync_input_tasks[-1]["subscription_target_media_identities"],
            [
                {
                    "openlist_path": completed["request"]["subscription_follow"][
                        "target_openlist_path"
                    ]
                    + "/凡人修仙传.S01E115.mkv",
                    "season_num": 1,
                    "episode_num": 115,
                }
            ],
        )
        self.assertEqual(len(service.subscription_cleanup_calls), 1)

    def test_restart_reuses_existing_staging_without_resubmitting_share(self):
        service, store, manager, application = self.build_components()
        service.subscription_entries = [
            {"fid": "video-115", "fn": "凡人修仙传.S01E115.mkv", "kind": "video", "episode": 115}
        ]
        payload = self.payload(application, service)
        task, _ = manager.create_import("owner-a", "fanren-staging-recovery", payload)
        staging = {
            "receive_root_folder_id": "temporary-root-cid",
            "receive_root_path": "/115/临时",
            "openlist_path": "/115/临时/追更任务/凡人修仙传/%s" % task["id"],
            "claimed_at": int(time.time()),
        }
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute(
                """
                update internal_api_imports
                set status = 'running', stage = 'staging', result_json = ?, info_hash = null
                where id = ?
                """,
                (json.dumps({"subscription_follow": {"staging": staging}}), task["id"]),
            )
            conn.commit()
        finally:
            conn.close()

        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed")
        self.assertEqual(service.submit_uris, [])
        self.assertEqual(service.subscription_prepare_calls, [])
        self.assertEqual(completed["result"]["subscription_follow"]["staging"], staging)

    def test_received_share_is_claimed_after_restart_without_resubmitting(self):
        service, store, manager, application = self.build_components()
        service.subscription_entries = [
            {"fid": "video-115", "fn": "凡人修仙传.S01E115.mkv", "kind": "video", "episode": 115}
        ]
        payload = self.payload(application, service)
        task, _ = manager.create_import("owner-a", "fanren-unclaimed-recovery", payload)
        staging = {
            "receive_root_folder_id": "temporary-root-cid",
            "receive_root_path": "/115/临时",
            "openlist_path": "/115/临时/追更任务/凡人修仙传/%s" % task["id"],
        }
        submit_result = {
            "tasks": [{"info_hash": "share:abc", "status_name": "success"}],
            "task_status": {"info_hash": "share:abc", "status_name": "success"},
            "raw": {"data": {"items": [{"name": "120集全"}]}},
        }
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute(
                """
                update internal_api_imports
                set status = 'running', stage = 'received_unclaimed', result_json = ?, info_hash = ?
                where id = ?
                """,
                (
                    json.dumps({"submit": submit_result, "subscription_follow": {"staging": staging}}),
                    "share:abc",
                    task["id"],
                ),
            )
            conn.commit()
        finally:
            conn.close()

        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed")
        self.assertEqual(service.submit_uris, [])
        self.assertEqual(len(service.subscription_claim_calls), 1)

    def test_restart_resubmits_completed_offline_task_when_direct_staging_is_empty(self):
        service, _store, manager, application = self.build_components()
        service.subscription_entries = [
            {"fid": "video-115", "fn": "凡人修仙传.S01E115.mkv", "kind": "video", "episode": 115}
        ]
        payload = self.payload(application, service)
        task, _ = manager.create_import("owner-a", "fanren-empty-direct-recovery", payload)
        staging = {
            "receive_mode": "direct_task_directory",
            "receive_root_folder_id": "temporary-root-cid",
            "receive_root_path": "/115/临时",
            "receive_folder_id": "task-folder-cid",
            "openlist_path": "/115/临时/追更任务/凡人修仙传/%s" % task["id"],
        }
        submit_result = {
            "submit_kind": "115_offline",
            "tasks": [{"info_hash": "OLDHASH", "status_name": "success"}],
            "task_status": {"info_hash": "OLDHASH", "status_name": "success"},
        }
        result = {
            "submit": submit_result,
            "task": {"info_hash": "OLDHASH", "status_name": "success"},
            "subscription_follow": {"staging": staging},
        }
        original_inspect = service.inspect_subscription_staging
        inspect_calls = []

        def inspect_after_redelivery(category, current_staging, season, episode_hints=None):
            inspect_calls.append(dict(current_staging))
            if len(inspect_calls) <= 2:
                return {
                    "entries": [],
                    "videos": [],
                    "verified_episodes": [],
                    "unknown_videos": [],
                    "duplicate_episodes": {},
                }
            return original_inspect(category, current_staging, season, episode_hints)

        service.inspect_subscription_staging = inspect_after_redelivery
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute(
                """
                update internal_api_imports
                set status = 'running', stage = 'received_unclaimed', result_json = ?, info_hash = ?
                where id = ?
                """,
                (json.dumps(result), "OLDHASH", task["id"]),
            )
            conn.commit()
        finally:
            conn.close()

        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed")
        self.assertEqual(service.reset_resubmit_calls, [("anime", "OLDHASH")])
        self.assertEqual(len(service.submit_uris), 1)
        self.assertEqual(service.submit_target_folder_ids, ["task-folder-cid"])
        self.assertGreaterEqual(len(inspect_calls), 3)

    def test_retry_preserves_received_subscription_share_without_resubmitting(self):
        service, store, manager, application = self.build_components()
        task, _ = manager.create_import("owner-a", "fanren-retry-unclaimed", self.payload(application, service))
        staging = {
            "receive_root_folder_id": "temporary-root-cid",
            "receive_root_path": "/115/temp",
            "openlist_path": "/115/temp/staging/retry-task",
        }
        submit_result = {
            "task_status": {"info_hash": "share:abc", "status_name": "success"},
            "raw": {"data": {"items": [{"name": "received-folder"}]}},
        }
        result = {
            "submit": submit_result,
            "task": {"info_hash": "share:abc", "status_name": "success"},
            "subscription_follow": {"staging": staging},
        }
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute(
                """
                update internal_api_imports
                set status = 'failed', stage = 'failed', result_json = ?, error = ?, info_hash = ?
                where id = ?
                """,
                (json.dumps(result), "OpenList move failed: code: 990007", "share:abc", task["id"]),
            )
            conn.commit()
        finally:
            conn.close()

        retried = manager.retry_import("owner-a", task["id"])

        self.assertEqual(retried["status"], "queued")
        self.assertEqual(retried["info_hash"], "share:abc")
        self.assertEqual(retried["result"]["submit"], submit_result)
        self.assertEqual(retried["result"]["subscription_follow"]["staging"], staging)

    def test_retry_preserves_active_subscription_offline_task_without_resubmitting(self):
        service, store, manager, application = self.build_components()
        task, _ = manager.create_import("owner-a", "fanren-retry-active-offline", self.payload(application, service))
        staging = {
            "receive_root_folder_id": "temporary-root-cid",
            "receive_root_path": "/115/temp",
            "openlist_path": "/115/temp/staging/retry-active",
        }
        submit_result = {
            "submit_kind": "115_offline",
            "tasks": [{"info_hash": "ACTIVEHASH", "status_name": "downloading"}],
            "task_status": {"info_hash": "ACTIVEHASH", "status_name": "downloading"},
        }
        result = {
            "submit": submit_result,
            "task": {"info_hash": "ACTIVEHASH", "status_name": "downloading", "percent_done": 0},
            "subscription_follow": {"staging": staging},
        }
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute(
                """
                update internal_api_imports
                set status = 'failed', stage = 'failed', result_json = ?, error = ?, info_hash = ?
                where id = ?
                """,
                (json.dumps(result), "temporary OpenList error", "ACTIVEHASH", task["id"]),
            )
            conn.commit()
        finally:
            conn.close()

        retried = manager.retry_import("owner-a", task["id"])

        self.assertEqual(retried["status"], "queued")
        self.assertEqual(retried["info_hash"], "ACTIVEHASH")
        self.assertEqual(retried["result"]["submit"], submit_result)

    def test_received_share_with_unknown_root_item_fails_without_resubmitting(self):
        service, store, manager, application = self.build_components()
        payload = self.payload(application, service)
        task, _ = manager.create_import("owner-a", "fanren-unclaimed-conflict", payload)
        staging = {
            "receive_root_folder_id": "temporary-root-cid",
            "receive_root_path": "/115/临时",
            "openlist_path": "/115/临时/追更任务/凡人修仙传/%s" % task["id"],
        }
        submit_result = {
            "tasks": [{"info_hash": "share:abc", "status_name": "success"}],
            "task_status": {"info_hash": "share:abc", "status_name": "success"},
            "raw": {"data": {"items": [{"name": "120集全"}]}},
        }

        def reject_claim(_staging, _submit_result, completed_task=None, stop_check=None):
            raise RuntimeError("subscription receive root cannot be claimed: unexpected=未知目录")

        service.claim_subscription_transfer = reject_claim
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute(
                """
                update internal_api_imports
                set status = 'running', stage = 'received_unclaimed', result_json = ?, info_hash = ?
                where id = ?
                """,
                (
                    json.dumps({"submit": submit_result, "subscription_follow": {"staging": staging}}),
                    "share:abc",
                    task["id"],
                ),
            )
            conn.commit()
        finally:
            conn.close()

        manager.start()
        try:
            failed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(failed["status"], "failed")
        self.assertIn("cannot be claimed", failed["error"])
        self.assertEqual(service.submit_uris, [])

    def test_force_duplicate_is_rejected_for_subscription_follow(self):
        service, store, manager, application = self.build_components()
        payload = self.payload(application, service)
        payload["force_duplicate"] = True
        with self.assertRaises(ApiError) as raised:
            manager.create_import("owner-a", "fanren-force", payload)
        self.assertEqual(raised.exception.code, "invalid_subscription_follow")

    def test_different_subscription_works_serialize_shared_receive_root(self):
        service, store, manager, application = self.build_components(workers=2, owner_workers=2)
        service.subscription_entries = [
            {"fid": "video-115", "fn": "凡人修仙传.S01E115.mkv", "kind": "video", "episode": 115}
        ]
        first_payload = self.payload(application, service)
        session_id, candidate_id, _ = self.search_candidate(
            application,
            owner_id="owner-b",
            query="另一部动画 更新至120集",
            category="anime",
        )
        second_payload = self.import_payload(
            session_id,
            candidate_id,
            category="anime",
            target=target_for("anime"),
        )
        second_payload.update(first_payload)
        second_payload["search_session_id"] = session_id
        second_payload["candidate_id"] = candidate_id
        second_payload["work_key"] = "另一部动画"
        second_payload["subscription_id"] = "subscription-other"
        first, _ = manager.create_import("owner-a", "fanren-shared-root-1", first_payload)
        second, _ = manager.create_import("owner-b", "fanren-shared-root-2", second_payload)

        manager.start()
        try:
            self.wait_final(manager, "owner-a", first["id"], timeout=5)
            self.wait_final(manager, "owner-b", second["id"], timeout=5)
        finally:
            manager.stop()

        self.assertEqual(service.subscription_receive_max_active, 1)

    def test_different_direct_subscription_works_do_not_serialize_receive(self):
        service, _store, manager, application = self.build_components(workers=2, owner_workers=2)
        service.subscription_entries = [
            {"fid": "video-115", "fn": "凡人修仙传.S01E115.mkv", "kind": "video", "episode": 115}
        ]
        original_prepare = service.prepare_subscription_staging

        def prepare_direct(category, import_id, work_key):
            staging = original_prepare(category, import_id, work_key)
            staging.update({"receive_mode": "direct_task_directory", "receive_folder_id": "task-" + import_id})
            return staging

        service.prepare_subscription_staging = prepare_direct
        receive_barrier = threading.Barrier(2)
        original_validate = service.validate_subscription_receive_root

        def validate_direct(current_staging):
            receive_barrier.wait(timeout=2)
            return original_validate(current_staging)

        service.validate_subscription_receive_root = validate_direct
        first_payload = self.payload(application, service)
        session_id, candidate_id, _ = self.search_candidate(
            application,
            owner_id="owner-b",
            query="另一部动画 更新至120集",
            category="anime",
        )
        second_payload = self.import_payload(
            session_id,
            candidate_id,
            category="anime",
            target=target_for("anime"),
        )
        second_payload.update(first_payload)
        second_payload["search_session_id"] = session_id
        second_payload["candidate_id"] = candidate_id
        second_payload["work_key"] = "另一部动画"
        second_payload["subscription_id"] = "subscription-other"
        first, _ = manager.create_import("owner-a", "fanren-direct-1", first_payload)
        second, _ = manager.create_import("owner-b", "fanren-direct-2", second_payload)

        manager.start()
        try:
            self.wait_final(manager, "owner-a", first["id"], timeout=5)
            self.wait_final(manager, "owner-b", second["id"], timeout=5)
        finally:
            manager.stop()

        self.assertGreaterEqual(service.subscription_receive_max_active, 2)


class SubscriptionPromotionTest(unittest.TestCase):
    def test_recent_failed_releases_keep_both_container_formats(self):
        releases = [
            ("吞噬星空.Swallowed.Star.2021.E247.2160p.WEB-DL.H265.AAC-ColorWEB", 247),
            ("凡人修仙传.A.Mortal's.Journey.S01E197.2020.2160p.WEB-DL.H265.10bit.HDR.AAC-ColorWEB", 197),
        ]
        service = PipelineBotService(BotConfig(token="token", allowed_user_ids={1}))
        from pipeline.internal_api import build_subscription_target_media_identities, target_media_identities_match

        for stem, episode in releases:
            with self.subTest(episode=episode):
                names = [stem + ".mkv", stem + ".mp4"]
                classified = classify_115_resource_entries(
                    [{"fid": str(i), "fn": name, "fc": "1"} for i, name in enumerate(names)]
                    + [{"fid": "ad", "fn": "【更多资源请访问 www.example.com】.MP4", "fc": "1"}],
                    1, expected_episodes=[episode],
                )
                self.assertEqual(classified["verified_episodes"], [episode])
                self.assertEqual(classified["duplicate_episodes"], {})
                self.assertEqual(classified["format_variants"], {str(episode): names})
                staging_path = "/115/temp/test"
                staging = {
                    "entries": [],
                    "videos": [{"path": staging_path + "/" + name, "name": name, "episode": episode} for name in names],
                }
                plan = service.plan_subscription_promotion(staging, [episode], 1)
                self.assertEqual([item["name"] for item in plan["files"]], names)
                identities = build_subscription_target_media_identities(
                    {"planned_files": plan["files"]}, "/115/anime/show", 1, [episode]
                )
                self.assertEqual(len(identities), 2)
                self.assertEqual({item["episode_num"] for item in identities}, {episode})
                self.assertFalse(target_media_identities_match(identities, identities[:1]))

    def test_episode_labels_in_multi_video_releases_override_codec_numbers(self):
        for label in ("E247", "EP247", "E-247"):
            self.assertEqual(parse_multi_video_episode("Show.2021." + label + ".2160p.H265.AAC.mkv", 1), 247)
        self.assertIsNone(parse_multi_video_episode("Show.S02E247.2021.H265.mkv", 1))
        self.assertIsNone(parse_multi_video_episode("Show.2021.2160p.mkv", 1))

    def test_other_duplicate_episode_layouts_remain_rejected(self):
        from pipeline.internal_api import build_subscription_target_media_identities

        service = PipelineBotService(BotConfig(token="token", allowed_user_ids={1}))
        for names in (
            ["Show.S01E197.1080p.mkv", "Show.S01E197.2160p.mp4"],
            ["Show.S01E197.mkv", "Show.S01E197.mkv"],
            ["Show.S01E197.mkv", "Show.S01E197.mp4", "Show.S01E197.avi"],
        ):
            with self.subTest(names=names):
                classified = classify_115_resource_entries(
                    [{"fid": str(i), "fn": name, "fc": "1"} for i, name in enumerate(names)],
                    1, expected_episodes=[197],
                )
                self.assertEqual(classified["duplicate_episodes"], {"197": names})
                videos = [{"path": "/115/temp/" + name, "name": name, "episode": 197, "kind": "video"} for name in names]
                with self.assertRaises(RuntimeError):
                    service.plan_subscription_promotion({"videos": videos}, [197], 1)
                with self.assertRaises(RuntimeError):
                    build_subscription_target_media_identities({"planned_files": videos}, "/115/anime/show", 1, [197])

    def test_msg_verification_accepts_format_pair_but_rejects_duplicate_rows(self):
        service = PipelineBotService(BotConfig(token="token", allowed_user_ids={1}))
        target = "/115/anime/show"
        rows = []

        class FakeMsg:
            def get_media(self, media_id):
                return next(row for row in rows if row["id"] == media_id)

        client = FakeMsg()
        service._build_msg_client = lambda: client
        for names, duplicate in (
            (["Show.S01E197.mkv", "Show.S01E197.mp4"], False),
            (["Show.S01E197.mkv", "Show.S01E197.mkv"], True),
            (["Show.S01E197.mkv", "Other.S01E197.mp4"], True),
        ):
            with self.subTest(names=names):
                rows[:] = [
                    {"id": str(i), "path": "cloud://openlist" + target + "/" + name,
                     "season_num": 1, "episode_num": 197, "library_id": "library-a", "library_root_id": "root-a"}
                    for i, name in enumerate(names)
                ]
                if names[0] == names[1]:
                    with self.assertRaisesRegex(RuntimeError, "uniquely identify"):
                        service.verify_subscription_msg_episodes("anime", target, 1, [197],
                            {"library_id": "library-a", "root_id": "root-a"}, rows)
                else:
                    result = service.verify_subscription_msg_episodes("anime", target, 1, [197],
                        {"library_id": "library-a", "root_id": "root-a"}, rows)
                    self.assertEqual(result["missing_episodes"], [])
                    self.assertEqual(bool(result["duplicate_episodes"]), duplicate)

    def test_partial_openlist_move_is_detected_by_target_verification(self):
        service = PipelineBotService(
            BotConfig(token="token", allowed_user_ids={1}, subscription_move_timeout_seconds=0)
        )
        target_path = category_to_openlist_path("anime").rstrip("/") + "/凡人修仙传 (2020)/Season 1"
        staging_path = category_to_openlist_path("anime").rstrip("/") + "/temp/凡人修仙传/task-1"

        class PartialMoveClient:
            def __init__(self):
                self.moved = []
                self.target_items = []

            def get_path(self, path):
                return {"code": 200, "data": {"name": "Season 1", "is_dir": True}}

            def list_all(self, path, refresh=False):
                if path == target_path:
                    return list(self.target_items)
                return []

            def move_names(self, src_dir, dst_dir, names):
                self.moved.append((src_dir, dst_dir, list(names)))
                self.target_items.append({"name": "凡人修仙传.S01E115.mkv", "is_dir": False})
                return {"code": 200, "data": {"message": "completed"}}

        client = PartialMoveClient()
        service._build_openlist_client = lambda: client
        service._build_115_client = lambda _category: (_ for _ in ()).throw(AssertionError("115 Open API must not be used"))
        staging = {
            "openlist_path": staging_path,
            "entries": [
                {"path": staging_path + "/凡人修仙传.S01E115.mkv", "name": "凡人修仙传.S01E115.mkv", "is_dir": False},
                {"path": staging_path + "/凡人修仙传.S01E115.zh-CN.srt", "name": "凡人修仙传.S01E115.zh-CN.srt", "is_dir": False},
            ]
        }
        plan = {
            "files": [
                {"path": staging_path + "/凡人修仙传.S01E115.mkv", "name": "凡人修仙传.S01E115.mkv", "episode": 115, "kind": "video"},
                {"path": staging_path + "/凡人修仙传.S01E115.zh-CN.srt", "name": "凡人修仙传.S01E115.zh-CN.srt", "kind": "sidecar"},
            ],
            "episodes": [115],
        }

        with self.assertRaisesRegex(RuntimeError, "OpenList move verification failed.*zh-(?:CN|cn)\\.srt"):
            service.promote_subscription_episodes("anime", staging, target_path, [115], 1, plan=plan)
        self.assertEqual(
            client.moved,
            [(staging_path, target_path, ["凡人修仙传.S01E115.mkv", "凡人修仙传.S01E115.zh-CN.srt"])],
        )

    def test_prepare_subscription_staging_uses_a_dedicated_115_receive_directory(self):
        service = PipelineBotService(
            BotConfig(token="token", allowed_user_ids={1}, subscription_staging_folder_id="temporary-root-cid")
        )

        class FakeClient115:
            def __init__(self):
                self.created = []
                self.names = {}

            def create_folder(self, name, parent_id):
                folder_id = "cid-%d" % (len(self.created) + 1)
                self.created.append((name, parent_id, folder_id))
                self.names[folder_id] = name
                return {"state": True, "data": {"file_id": folder_id}}

            def get_folder_info(self, folder_id):
                return {"state": True, "data": {"file_id": folder_id, "file_name": self.names[folder_id]}}

        client = FakeClient115()
        service._build_115_client = lambda _category: client
        service._build_openlist_client = lambda: (_ for _ in ()).throw(AssertionError("OpenList mkdir must not be used"))

        staging = service.prepare_subscription_staging("anime", "import-1", "凡人修仙传")

        self.assertEqual(staging["receive_mode"], "direct_task_directory")
        self.assertEqual(staging["receive_root_folder_id"], "temporary-root-cid")
        self.assertEqual(staging["receive_folder_id"], "cid-3")
        self.assertEqual(staging["receive_root_path"], "/115/临时")
        self.assertTrue(staging["openlist_path"].startswith("/115/临时/追更任务/凡人修仙传/"))
        self.assertEqual(
            client.created,
            [
                ("追更任务", "temporary-root-cid", "cid-1"),
                ("凡人修仙传", "cid-1", "cid-2"),
                ("import-1", "cid-2", "cid-3"),
            ],
        )

    def test_direct_subscription_receive_waits_for_count_without_moving_top_level_names(self):
        service = PipelineBotService(
            BotConfig(
                token="token",
                allowed_user_ids={1},
                subscription_move_timeout_seconds=1,
                subscription_move_poll_seconds=0,
            )
        )
        staging = {
            "receive_mode": "direct_task_directory",
            "receive_root_path": "/115/临时",
            "receive_folder_id": "task-cid",
            "openlist_path": "/115/临时/追更任务/show/import-1",
        }

        class FakeOpenList:
            def __init__(self):
                self.list_calls = 0
                self.moves = []

            def list_all(self, path, refresh=False):
                self.list_calls += 1
                self.last_list = (path, refresh)
                if self.list_calls == 1:
                    return [{"name": "01.mkv"}]
                return [{"name": "01.mkv"}, {"name": "02.mkv"}]

            def move_names(self, src_dir, dst_dir, names):
                self.moves.append((src_dir, dst_dir, names))

        client = FakeOpenList()
        service._build_openlist_client = lambda: client
        claimed = service.claim_subscription_transfer(
            staging,
            {
                "submit_kind": "115_share_receive",
                "raw": {"data": {"items": [{"name": "original-a"}, {"name": "original-b"}]}},
            },
        )

        self.assertEqual(claimed["received_item_count"], 2)
        self.assertIsInstance(claimed["claimed_at"], int)
        self.assertEqual(client.last_list, (staging["openlist_path"], True))
        self.assertEqual(client.moves, [])

    def test_prepare_subscription_staging_reuses_verified_existing_115_ancestors(self):
        root = "/115/temp"
        service = PipelineBotService(
            BotConfig(token="token", allowed_user_ids={1}, subscription_staging_root=root, subscription_staging_folder_id="root-cid")
        )

        class FakeClient115:
            def __init__(self):
                self.created = []
                self.listed = []

            def create_folder(self, name, parent_id):
                self.created.append((name, parent_id))
                raise RuntimeError("folder already exists")

            def list_all_files(self, folder_id):
                self.listed.append(folder_id)
                entries = {
                    "root-cid": [{"cid": "reserved-cid", "fn": "追更任务", "fc": "0"}],
                    "reserved-cid": [{"cid": "show-cid", "fn": "show", "fc": "0"}],
                    "show-cid": [{"cid": "task-cid", "fn": "import-1", "fc": "0"}],
                }
                return entries[folder_id]

            def get_folder_info(self, folder_id):
                names = {"reserved-cid": "追更任务", "show-cid": "show", "task-cid": "import-1"}
                return {"state": True, "data": {"file_id": folder_id, "file_name": names[folder_id]}}

        client = FakeClient115()
        service._build_115_client = lambda _category: client
        staging = service.prepare_subscription_staging("anime", "import-1", "show")

        self.assertEqual(staging["receive_folder_id"], "task-cid")
        self.assertEqual(client.created, [("追更任务", "root-cid"), ("show", "reserved-cid"), ("import-1", "show-cid")])
        self.assertEqual(client.listed, ["root-cid", "reserved-cid", "show-cid"])
        self.assertEqual(staging["openlist_path"], root + "/追更任务/show/import-1")

    def test_staging_inspection_and_cleanup_use_only_openlist_paths(self):
        service = PipelineBotService(BotConfig(token="token", allowed_user_ids={1}))
        staging = {
            "receive_root_folder_id": "temporary-root-cid",
            "receive_root_path": "/115/临时",
            "openlist_path": "/115/临时/追更任务/凡人修仙传/import-1",
        }

        class FakeOpenList:
            def __init__(self):
                self.removed = []
                self.listed = []

            def list_all(self, path, refresh=False):
                self.listed.append((path, refresh))
                self.last_list = (path, refresh)
                return [{"name": "凡人修仙传.S01E115.mkv", "is_dir": False}]

            def list_path(self, path, refresh=False, page=1, per_page=1):
                self.listed.append((path, refresh))
                return {
                    "code": 200,
                    "data": {
                        "content": [{"name": "existing-task", "is_dir": True}],
                        "total": 1,
                    },
                }

            def remove_names(self, parent, names):
                self.removed.append((parent, list(names)))

        client = FakeOpenList()
        service._build_openlist_client = lambda: client
        service._build_115_client = lambda _category: (_ for _ in ()).throw(AssertionError("115 Open API must not be used"))

        inspected = service.inspect_subscription_staging("anime", staging, 1)
        cleanup = service.cleanup_subscription_staging("anime", staging)

        self.assertEqual(inspected["verified_episodes"], [115])
        self.assertEqual(
            client.listed,
            [
                (staging["openlist_path"], False),
                ("/115/临时/追更任务/凡人修仙传", True),
            ],
        )
        self.assertEqual(client.removed, [("/115/临时/追更任务/凡人修仙传", ["import-1"])])
        self.assertFalse(cleanup["parent_pruned"])

    def test_staging_cleanup_prunes_empty_work_parent(self):
        service = PipelineBotService(BotConfig(token="token", allowed_user_ids={1}))
        staging = {
            "openlist_path": "/115/临时/追更任务/series-4790edb7/import-1",
        }

        class FakeOpenList:
            def __init__(self):
                self.removed = []
                self.listed = []

            def remove_names(self, parent, names):
                self.removed.append((parent, list(names)))

            def list_path(self, path, refresh=False, page=1, per_page=1):
                self.listed.append((path, refresh, page, per_page))
                return {"code": 200, "data": {"content": [], "total": 0}}

        client = FakeOpenList()
        service._build_openlist_client = lambda: client

        cleanup = service.cleanup_subscription_staging("anime", staging)

        self.assertEqual(
            client.removed,
            [
                ("/115/临时/追更任务/series-4790edb7", ["import-1"]),
                ("/115/临时/追更任务", ["series-4790edb7"]),
            ],
        )
        self.assertEqual(
            client.listed,
            [("/115/临时/追更任务/series-4790edb7", True, 1, 1)],
        )
        self.assertTrue(cleanup["parent_pruned"])

    def test_staging_cleanup_is_idempotent_when_task_and_parent_are_absent(self):
        service = PipelineBotService(BotConfig(token="token", allowed_user_ids={1}))
        staging = {
            "openlist_path": "/115/临时/追更任务/series-4790edb7/import-1",
        }

        class MissingOpenList:
            def remove_names(self, _parent, _names):
                raise RuntimeError("OpenList remove failed: object not found")

            def list_path(self, _path, refresh=False, page=1, per_page=1):
                raise RuntimeError("OpenList list failed: object not found")

        service._build_openlist_client = lambda: MissingOpenList()

        cleanup = service.cleanup_subscription_staging("anime", staging)

        self.assertTrue(cleanup["task_already_absent"])
        self.assertTrue(cleanup["parent_already_absent"])
        self.assertFalse(cleanup["parent_pruned"])

    def test_parent_prune_failure_does_not_undo_task_cleanup(self):
        service = PipelineBotService(BotConfig(token="token", allowed_user_ids={1}))
        staging = {
            "openlist_path": "/115/临时/追更任务/series-4790edb7/import-1",
        }

        class ParentListFailureOpenList:
            def __init__(self):
                self.removed = []

            def remove_names(self, parent, names):
                self.removed.append((parent, list(names)))

            def list_path(self, _path, refresh=False, page=1, per_page=1):
                raise RuntimeError("OpenList list failed: connection timed out")

        client = ParentListFailureOpenList()
        service._build_openlist_client = lambda: client

        cleanup = service.cleanup_subscription_staging("anime", staging)

        self.assertEqual(
            client.removed,
            [("/115/临时/追更任务/series-4790edb7", ["import-1"])],
        )
        self.assertEqual(
            cleanup["parent_prune_error"],
            "OpenList list failed: connection timed out",
        )
        self.assertFalse(cleanup["parent_pruned"])

    def test_failed_staging_with_content_is_retained_before_promotion(self):
        service = PipelineBotService(BotConfig(token="token", allowed_user_ids={1}))
        staging = {
            "openlist_path": "/115/临时/追更任务/series-4790edb7/import-1",
        }

        class NonEmptyOpenList:
            def __init__(self):
                self.removed = []

            def list_path(self, path, refresh=False, page=1, per_page=1):
                self.last_list = (path, refresh)
                return {
                    "code": 200,
                    "data": {
                        "content": [{"name": "吞噬星空.S05E139.mkv", "is_dir": False}],
                        "total": 1,
                    },
                }

            def remove_names(self, parent, names):
                self.removed.append((parent, list(names)))

        client = NonEmptyOpenList()
        service._build_openlist_client = lambda: client

        settlement = service.settle_subscription_staging(
            "anime",
            staging,
            "failed",
            promoted=False,
        )

        self.assertEqual(settlement["status"], "retained")
        self.assertEqual(settlement["reason"], "retryable_content_before_promotion")
        self.assertEqual(settlement["entry_count"], 1)
        self.assertEqual(client.removed, [])

    def test_staging_cleanup_rejects_paths_outside_task_root(self):
        service = PipelineBotService(BotConfig(token="token", allowed_user_ids={1}))
        service._build_openlist_client = lambda: object()

        with self.assertRaisesRegex(RuntimeError, "outside the task root"):
            service.cleanup_subscription_staging(
                "anime",
                {"openlist_path": "/115/临时/other/import-1"},
            )

    def test_subscription_staging_does_not_create_directories_through_openlist(self):
        service = PipelineBotService(
            BotConfig(token="token", allowed_user_ids={1}, subscription_staging_folder_id="temporary-root-cid")
        )

        class FakeClient115:
            def __init__(self):
                self.created = []

            def create_folder(self, name, parent_id):
                folder_id = "cid-%d" % (len(self.created) + 1)
                self.created.append((name, parent_id, folder_id))
                return {"state": True, "data": {"file_id": folder_id}}

            def get_folder_info(self, folder_id):
                return {"state": True, "data": {"file_id": folder_id, "file_name": self.created[int(folder_id.split("-")[-1]) - 1][0]}}

        service._build_115_client = lambda _category: FakeClient115()
        service._build_openlist_client = lambda: (_ for _ in ()).throw(AssertionError("OpenList mkdir must not be used"))

        staging = service.prepare_subscription_staging("anime", "import-1", "凡人修仙传")

        self.assertEqual(staging["receive_mode"], "direct_task_directory")


class ImportWorkerRecoveryTest(InternalApiTestCase):
    def test_worker_retries_after_transient_sqlite_claim_error(self):
        service, store, manager, application = self.build_components(workers=1, owner_workers=1)
        session_id, candidate_id, _ = self.search_candidate(application)
        task, _ = manager.create_import(
            "owner-a", "sqlite-retry-key", self.import_payload(session_id, candidate_id)
        )
        original_claim = store.claim_next_import
        claim_calls = []

        def flaky_claim(blocked_owners):
            claim_calls.append(set(blocked_owners))
            if len(claim_calls) == 1:
                raise sqlite3.OperationalError("disk I/O error")
            return original_claim(blocked_owners)

        store.claim_next_import = flaky_claim
        manager.start()
        try:
            completed = self.wait_final(manager, "owner-a", task["id"])
        finally:
            manager.stop()

        self.assertEqual(completed["status"], "completed")
        self.assertGreaterEqual(len(claim_calls), 2)


class ImportConcurrencyTest(InternalApiTestCase):
    def create_task(self, manager, application, owner, key, query, target):
        session_id, candidate_id, _ = self.search_candidate(
            application,
            owner_id=owner,
            query="%s|%s" % (owner, query),
        )
        payload = self.import_payload(session_id, candidate_id, target=target)
        payload["owner_id"] = owner
        return manager.create_import(owner, key, payload)[0]

    def test_deferred_offline_wait_is_claimed_after_newer_normal_task(self):
        service, store, manager, application = self.build_components(workers=1, owner_workers=1)
        first = self.create_task(manager, application, "owner-a", "first", "first", {**TARGET, "root_id": "r1"})
        second = self.create_task(manager, application, "owner-a", "second", "second", {**TARGET, "root_id": "r2"})

        claimed = store.claim_next_import(set())
        other_id = second["id"] if claimed["id"] == first["id"] else first["id"]
        store.save_running(claimed["id"], "waiting_download")
        store.defer_waiting_import(claimed["id"])

        next_task = store.claim_next_import(set())
        self.assertEqual(next_task["id"], other_id)
        deferred = store.get_import("owner-a", claimed["id"])
        self.assertEqual((deferred["status"], deferred["stage"]), ("queued", "waiting_download"))

    def test_long_offline_wait_yields_worker_to_later_task(self):
        class WaitingFirstService(FakePipelineService):
            def task_status(self, category, info_hash):
                self.task_status_calls.append((category, info_hash))
                if info_hash == "HASH001":
                    return {
                        "info_hash": info_hash,
                        "name": "slow",
                        "status_name": "downloading",
                        "percent_done": 25,
                    }
                return {
                    "info_hash": info_hash,
                    "name": "ready",
                    "status_name": "success",
                    "percent_done": 100,
                }

        service = WaitingFirstService(download_delay=0.001)
        service, store, manager, application = self.build_components(
            service,
            workers=1,
            owner_workers=1,
            poll_seconds=0.005,
            offline_wait_slice_seconds=0.02,
        )
        slow = self.create_task(manager, application, "owner-a", "slow", "slow", {**TARGET, "root_id": "r1"})
        ready = self.create_task(manager, application, "owner-a", "ready", "ready", {**TARGET, "root_id": "r2"})
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute("update internal_api_imports set created_at = 1 where id = ?", (slow["id"],))
            conn.execute("update internal_api_imports set created_at = 2 where id = ?", (ready["id"],))
            conn.commit()
        finally:
            conn.close()

        manager.start()
        try:
            deadline = time.time() + 2
            while len(service.submit_uris) < 2 and time.time() < deadline:
                time.sleep(0.01)
            self.assertEqual(len(service.submit_uris), 2)
            self.assertTrue(service.submit_uris[0].endswith("SLOW"))
            self.assertTrue(service.submit_uris[1].endswith("READY"))
        finally:
            manager.stop()

    def test_global_and_owner_worker_limits(self):
        service = FakePipelineService(sync_delay=0.2)
        service, store, manager, application = self.build_components(service, workers=3, owner_workers=2)
        tasks = [
            ("owner-a", self.create_task(manager, application, "owner-a", "a1", "a1", {**TARGET, "root_id": "r1"})),
            ("owner-a", self.create_task(manager, application, "owner-a", "a2", "a2", {**TARGET, "root_id": "r2"})),
            ("owner-a", self.create_task(manager, application, "owner-a", "a3", "a3", {**TARGET, "root_id": "r3"})),
            ("owner-b", self.create_task(manager, application, "owner-b", "b1", "b1", {**TARGET, "root_id": "r4"})),
            ("owner-c", self.create_task(manager, application, "owner-c", "c1", "c1", {**TARGET, "root_id": "r5"})),
        ]
        manager.start()
        try:
            for owner, task in tasks:
                self.assertEqual(self.wait_final(manager, owner, task["id"], timeout=5)["status"], "completed")
        finally:
            manager.stop()

        self.assertEqual(service.max_active, 3)
        self.assertEqual(service.max_by_owner["owner-a"], 2)

    def test_same_library_and_root_only_serializes_msg_sync(self):
        service = FakePipelineService(sync_delay=0.08, download_delay=0.08)
        service, store, manager, application = self.build_components(service, workers=3, owner_workers=2)
        first = self.create_task(manager, application, "owner-a", "same-1", "same1", TARGET)
        second = self.create_task(manager, application, "owner-b", "same-2", "same2", TARGET)
        manager.start()
        try:
            self.wait_final(manager, "owner-a", first["id"], timeout=5)
            self.wait_final(manager, "owner-b", second["id"], timeout=5)
        finally:
            manager.stop()

        self.assertEqual(service.max_by_target[(TARGET["library_id"], TARGET["root_id"])], 1)
        self.assertEqual(service.max_download_active, 2)

    def test_different_roots_can_sync_concurrently(self):
        service = FakePipelineService(sync_delay=0.08)
        service, store, manager, application = self.build_components(service, workers=3, owner_workers=2)
        first_target = {**TARGET, "root_id": "root-one"}
        second_target = {**TARGET, "root_id": "root-two"}
        first = self.create_task(manager, application, "owner-a", "different-1", "different1", first_target)
        second = self.create_task(manager, application, "owner-b", "different-2", "different2", second_target)
        manager.start()
        try:
            self.wait_final(manager, "owner-a", first["id"], timeout=5)
            self.wait_final(manager, "owner-b", second["id"], timeout=5)
        finally:
            manager.stop()

        self.assertEqual(service.max_active, 2)


class HttpAuthenticationTest(InternalApiTestCase):
    def test_pipeline_no_longer_exposes_danmaku_routes(self):
        server = InternalApiServer(FakePipelineService(), self.db_path, token="secret", port=free_tcp_port(), workers=1, owner_workers=1)
        server.start()
        try:
            for path in ('match', 'comment', 'parse', 'season/prewarm'):
                request = urllib.request.Request('http://127.0.0.1:%d/v1/danmaku/%s' % (server._httpd.server_address[1], path),
                    data=b'{}', headers={'Authorization': 'Bearer secret', 'Content-Type': 'application/json'})
                with self.assertRaises(urllib.error.HTTPError) as error:
                    urllib.request.urlopen(request, timeout=2)
                self.assertEqual(error.exception.code, 404)
        finally:
            server.stop()

    def test_health_is_public_but_other_endpoints_require_bearer(self):
        service = FakePipelineService()
        port = free_tcp_port()
        server = InternalApiServer(service, self.db_path, token="secret", port=port, workers=1, owner_workers=1)
        server.start()
        try:
            with urllib.request.urlopen("http://127.0.0.1:%d/health" % port, timeout=2) as response:
                body = json.loads(response.read().decode("utf-8"))
            self.assertEqual(body, {"status": "ok"})

            search_request = urllib.request.Request(
                "http://127.0.0.1:%d/v1/search" % port,
                data=json.dumps({"owner_id": "owner-a"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as raised:
                urllib.request.urlopen(search_request, timeout=2)
            self.assertEqual(raised.exception.code, 401)
            unauthorized = json.loads(raised.exception.read().decode("utf-8"))
            self.assertEqual(unauthorized["error"]["code"], "unauthorized")
        finally:
            server.stop()

    def test_http_migration_endpoints_require_token_and_reuse_bot_service(self):
        service = FakePipelineService()
        port = free_tcp_port()
        server = InternalApiServer(service, self.db_path, token="secret", port=port, workers=1, owner_workers=1)
        server.start()
        payload = {
            "owner_id": "admin-id",
            "target_category": "anime",
            "candidate": {
                "title": "作品",
                "category": "tv",
                "library_id": "tv-library",
                "library_root_id": "tv-root",
                "source_openlist_path": "/115/剧集/作品",
                "source_kind": "folder",
            },
        }
        try:
            validated = http_json(
                "http://127.0.0.1:%d/v1/migrations/validate" % port,
                payload,
                token="secret",
            )
            applied = http_json(
                "http://127.0.0.1:%d/v1/migrations/apply" % port,
                payload,
                token="secret",
            )
            self.assertEqual(validated["target_openlist_path"], "/115/动漫/作品")
            self.assertTrue(applied["openlist_moved"])
            self.assertEqual(len(service.migration_validate_calls), 1)
            self.assertEqual(len(service.migration_apply_calls), 1)
        finally:
            server.stop()

    def test_http_duplicate_response_contains_safe_summary(self):
        service = FakePipelineService(
            duplicate={
                "level": "weak",
                "reason": "mediastation_title",
                "source": "MediaStationGo",
                "title": "Sintel",
                "media_id": "media-existing",
                "can_force": True,
                "path": "/sensitive/path",
            }
        )
        port = free_tcp_port()
        server = InternalApiServer(service, self.db_path, token="secret", port=port, workers=1, owner_workers=1)
        server.start()
        try:
            search = http_json(
                "http://127.0.0.1:%d/v1/search" % port,
                {"owner_id": "owner-a", "query": "Sintel", "category": "movie", "source": "default"},
                token="secret",
            )
            payload = {
                "owner_id": "owner-a",
                "search_session_id": search["session_id"],
                "candidate_id": search["items"][0]["candidate_id"],
                "category": "movie",
                **TARGET,
            }
            with self.assertRaises(urllib.error.HTTPError) as raised:
                http_json(
                    "http://127.0.0.1:%d/v1/imports" % port,
                    payload,
                    token="secret",
                    headers={"Idempotency-Key": "http-duplicate"},
                )
            self.assertEqual(raised.exception.code, 409)
            error = json.loads(raised.exception.read().decode("utf-8"))["error"]
            self.assertEqual(error["code"], "duplicate_media")
            self.assertEqual(error["duplicate"]["media_id"], "media-existing")
            self.assertTrue(error["duplicate"]["can_force"])
            self.assertNotIn("path", error["duplicate"])
            self.assertEqual(service.submit_uris, [])
        finally:
            server.stop()

    def test_http_manual_candidate_endpoint_uses_bearer_and_returns_session(self):
        service = FakePipelineService()
        port = free_tcp_port()
        server = InternalApiServer(service, self.db_path, token="secret", port=port, workers=1, owner_workers=1)
        server.start()
        try:
            info_hash = "0123456789abcdef0123456789abcdef01234567"
            result = http_json(
                "http://127.0.0.1:%d/v1/manual-candidates" % port,
                {
                    "owner_id": "owner-a",
                    "input": "magnet:?xt=urn:btih:%s&dn=Sintel" % info_hash,
                    "title": "Sintel",
                    "category": "movie",
                },
                token="secret",
            )
            self.assertTrue(result["session_id"])
            self.assertEqual(result["items"][0]["resource_type"], "magnet")
            self.assertEqual(result["metadata"]["manual_kind"], "magnet")
        finally:
            server.stop()

    def test_http_subtitle_search_uses_bearer_and_hides_raw_candidate(self):
        service = FakePipelineService()
        port = free_tcp_port()
        server = InternalApiServer(service, self.db_path, token="secret", port=port, workers=1, owner_workers=1)
        server.start()
        try:
            result = http_json(
                "http://127.0.0.1:%d/v1/subtitles/search" % port,
                {"owner_id": "admin", "media_id": "media-1"},
                token="secret",
            )
            self.assertEqual(result["items"][0]["provider"], "subtitlecat")
            self.assertNotIn("candidate", result["items"][0])
            self.assertNotIn("provider_id", result["items"][0])
            self.assertRegex(result["items"][0]["application_key"], r"^[0-9a-f]{64}$")
        finally:
            server.stop()


def free_tcp_port():
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]
    finally:
        sock.close()


def http_json(url, payload, token=None, headers=None):
    request_headers = {"Content-Type": "application/json", **dict(headers or {})}
    if token:
        request_headers["Authorization"] = "Bearer " + token
    request = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers=request_headers,
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=2) as response:
        return json.loads(response.read().decode("utf-8"))


if __name__ == "__main__":
    unittest.main()
