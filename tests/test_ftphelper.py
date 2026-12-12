"""FTP helpers: listing cache, connection recovery, and the upload path."""

from __future__ import annotations

import ftplib
import queue
import threading
from typing import Any, Dict

import pytest
from conftest import FakeFTP, dir_line, drain, file_line

from autofastdl import autofastdl as app


@pytest.fixture(autouse=True)
def reset_cache() -> None:
    # Clear the attributes rather than rebinding _cache: replacing the object
    # would substitute the production storage type and hide a regression from
    # threading.local() back to shared state.
    for attribute in ("ftp", "path", "resp"):
        try:
            delattr(app.FTPHelper._cache, attribute)
        except AttributeError:
            pass


class TestFileExists:
    def test_detects_a_file_in_the_listing(self, config: Dict[str, Any]) -> None:
        ftp = FakeFTP({"/fastdl/css/maps": [file_line("a.bsp.bz2")]})
        assert app.FTPHelper.file_exists(ftp, "/fastdl/css/maps/a.bsp.bz2")
        assert not app.FTPHelper.file_exists(ftp, "/fastdl/css/maps/b.bsp.bz2")

    def test_directories_are_not_files(self, config: Dict[str, Any]) -> None:
        ftp = FakeFTP({"/fastdl/css": [dir_line("maps")]})
        assert not app.FTPHelper.file_exists(ftp, "/fastdl/css/maps")

    def test_cache_is_per_thread(self, config: Dict[str, Any]) -> None:
        """
        The cache used to live on the shared function object while each worker
        held its own connection, so one thread could answer from a listing
        another had fetched for a different directory.
        """
        listing = {
            "/fastdl/a": [file_line("only-in-a.bz2")],
            "/fastdl/b": [file_line("only-in-b.bz2")],
        }

        # Populate this thread's cache.
        assert app.FTPHelper.file_exists(FakeFTP(listing), "/fastdl/a/only-in-a.bz2")
        assert app.FTPHelper._cache.path == "/fastdl/a"

        seen: Dict[str, Any] = {}

        def other_worker() -> None:
            # A second worker must start from an empty cache rather than
            # inheriting -- or clobbering -- this one's.
            seen["before"] = getattr(app.FTPHelper._cache, "path", None)
            seen["result"] = app.FTPHelper.file_exists(
                FakeFTP(listing), "/fastdl/b/only-in-b.bz2"
            )
            seen["after"] = app.FTPHelper._cache.path

        thread = threading.Thread(target=other_worker)
        thread.start()
        thread.join()

        assert seen["before"] is None
        assert seen["result"] is True
        assert seen["after"] == "/fastdl/b"
        # The other worker must not have disturbed this thread's cache.
        assert app.FTPHelper._cache.path == "/fastdl/a"

    def test_failed_listing_does_not_poison_the_cache(
        self, config: Dict[str, Any]
    ) -> None:
        class Failing(FakeFTP):
            def dir(self, path: str, callback: Any) -> None:
                raise ftplib.error_temp("421 timeout")

        ftp = Failing()
        assert not app.FTPHelper.file_exists(ftp, "/fastdl/css/maps/a.bsp.bz2")
        # A later good listing must be consulted rather than a stale empty one.
        good = FakeFTP({"/fastdl/css/maps": [file_line("a.bsp.bz2")]})
        assert app.FTPHelper.file_exists(good, "/fastdl/css/maps/a.bsp.bz2")


class TestEnsureConnection:
    def test_returns_a_live_connection_unchanged(self, config: Dict[str, Any]) -> None:
        ftp = FakeFTP()
        assert app.FTPHelper.EnsureConnection(ftp) is ftp

    def test_reconnects_after_a_transient_failure(
        self, config: Dict[str, Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(app, "sleep", lambda seconds: None)
        replacement = FakeFTP()
        monkeypatch.setattr(
            app.FTPHelper, "GetConnection", staticmethod(lambda: replacement)
        )
        dead = FakeFTP()
        dead.noop_failures = 1
        assert app.FTPHelper.EnsureConnection(dead) is replacement

    def test_idle_timeout_reconnects_at_once_and_quietly(
        self,
        config: Dict[str, Any],
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """
        Every idle close by the server ("421 Idle timeout") cost a 10-second
        sleep and two log lines before the next job could run.
        """
        slept: list = []
        monkeypatch.setattr(app, "sleep", slept.append)
        replacement = FakeFTP()
        monkeypatch.setattr(
            app.FTPHelper, "GetConnection", staticmethod(lambda: replacement)
        )
        idle = FakeFTP()
        idle.noop_failures = 1
        assert app.FTPHelper.EnsureConnection(idle) is replacement
        assert slept == []
        assert "Failed sending a NOOP command" not in caplog.text

    def test_backoff_resumes_when_reconnecting_fails(
        self, config: Dict[str, Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        slept: list = []
        monkeypatch.setattr(app, "sleep", slept.append)
        attempts = iter([OSError("down"), None])
        replacement = FakeFTP()

        def connect() -> FakeFTP:
            error = next(attempts)
            if error:
                raise error
            return replacement

        monkeypatch.setattr(app.FTPHelper, "GetConnection", staticmethod(connect))
        dead = FakeFTP()
        dead.noop_failures = 999
        assert app.FTPHelper.EnsureConnection(dead) is replacement
        assert slept == [10]

    def test_closed_connection_is_replaced_without_waiting(
        self, config: Dict[str, Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A connection closed after a failed upload must not cost a retry delay."""
        slept: list = []
        monkeypatch.setattr(app, "sleep", slept.append)
        replacement = FakeFTP()
        monkeypatch.setattr(
            app.FTPHelper, "GetConnection", staticmethod(lambda: replacement)
        )
        closed = FakeFTP()
        closed.close()
        assert app.FTPHelper.EnsureConnection(closed) is replacement
        assert slept == []

    def test_raises_once_the_retry_budget_is_spent(
        self, config: Dict[str, Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """
        `while retry < retry_max` exits with retry == retry_max, so the
        following `if retry > retry_max` bailout could never fire and the job
        ran against a dead connection.
        """
        monkeypatch.setattr(app, "sleep", lambda seconds: None)
        monkeypatch.setattr(
            app.FTPHelper,
            "GetConnection",
            staticmethod(lambda: (_ for _ in ()).throw(OSError("down"))),
        )
        dead = FakeFTP()
        dead.noop_failures = 999
        with pytest.raises(ConnectionError):
            app.FTPHelper.EnsureConnection(dead)


class TestWorker:
    def test_unrecoverable_failure_signals_the_process(
        self, config: Dict[str, Any], jobs: queue.Queue, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """
        sys.exit() in a worker thread only unwinds that thread, so the pool
        silently shrank and the queue stopped draining.
        """
        monkeypatch.setattr(app, "fatal_error", threading.Event())
        monkeypatch.setattr(
            app.FTPHelper,
            "GetConnection",
            staticmethod(lambda: (_ for _ in ()).throw(OSError("refused"))),
        )
        app.FTPHelper.Worker()
        assert app.fatal_error.is_set()


class TestRmtree:
    def test_removes_files_then_directories_depth_first(
        self, config: Dict[str, Any]
    ) -> None:
        ftp = FakeFTP(
            {
                "/fastdl/css/maps": [file_line("a.bsp.bz2"), dir_line("sub")],
                "/fastdl/css/maps/sub": [file_line("b.bsp.bz2")],
            }
        )
        app.FTPHelper.rmtree(ftp, "/fastdl/css/maps")
        assert ftp.deleted == [
            "/fastdl/css/maps/a.bsp.bz2",
            "/fastdl/css/maps/sub/b.bsp.bz2",
        ]
        # Children before parents, or RMD fails on a non-empty directory.
        assert ftp.removed_dirs == ["/fastdl/css/maps/sub", "/fastdl/css/maps"]


class TestCompress:
    def test_uploads_to_a_temporary_name_then_renames(
        self, config: Dict[str, Any], tmp_path: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """
        STOR wrote straight to the final name, so an interrupted transfer left
        a truncated .bz2 that clients would download and fail to decompress.
        """
        monkeypatch.setattr(app, "commonprefix_ftp", "/fastdl", raising=False)
        source = tmp_path / "a.bsp"
        source.write_bytes(b"map data")
        ftp = FakeFTP({"/fastdl/css/maps": []})

        app.AsyncFunc.Compress(
            ftp, (str(source), "/fastdl/css/maps/a.bsp.bz2", str(tmp_path))
        )

        assert len(ftp.stored) == 1
        assert ftp.stored[0].startswith("/fastdl/css/maps/a.bsp.bz2.part-")
        assert ftp.renamed == [(ftp.stored[0], "/fastdl/css/maps/a.bsp.bz2")]

    def test_failed_upload_keeps_the_previous_remote_file(
        self, config: Dict[str, Any], tmp_path: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """
        The remote file was deleted *before* compressing the replacement, so a
        failure lost a working asset permanently.
        """
        monkeypatch.setattr(app, "commonprefix_ftp", "/fastdl", raising=False)
        source = tmp_path / "a.bsp"
        source.write_bytes(b"map data")

        class FailingUpload(FakeFTP):
            def storbinary(self, command: str, handle: Any) -> None:
                raise ftplib.error_temp("426 transfer aborted")

        cleanup = FakeFTP()
        monkeypatch.setattr(
            app.FTPHelper, "GetConnection", staticmethod(lambda: cleanup)
        )
        monkeypatch.setattr(app, "schedule_upload_retry", lambda *args: True)
        ftp = FailingUpload({"/fastdl/css/maps": [file_line("a.bsp.bz2")]})
        app.AsyncFunc.Compress(
            ftp, (str(source), "/fastdl/css/maps/a.bsp.bz2", str(tmp_path))
        )

        # The live archive must survive, and only the partial is cleaned up.
        deleted = ftp.deleted + cleanup.deleted
        assert "/fastdl/css/maps/a.bsp.bz2" not in deleted
        assert ftp.renamed == []
        assert len(cleanup.deleted) == 1 and ".part-" in cleanup.deleted[0]

    def test_failed_upload_drops_the_out_of_step_connection(
        self, config: Dict[str, Any], tmp_path: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """
        An aborted STOR leaves its "452 No space left on device" reply unread,
        so the DELE that followed on the same connection read that reply
        instead of its own, and so did every later command: the partial file
        stayed on the host and the next uploads failed too.
        """
        monkeypatch.setattr(app, "commonprefix_ftp", "/fastdl", raising=False)
        monkeypatch.setattr(app, "schedule_upload_retry", lambda *args: True)
        cleanup = FakeFTP()
        monkeypatch.setattr(
            app.FTPHelper, "GetConnection", staticmethod(lambda: cleanup)
        )
        source = tmp_path / "a.bsp"
        source.write_bytes(b"map data")

        class FailingUpload(FakeFTP):
            def storbinary(self, command: str, handle: Any) -> None:
                raise ftplib.error_temp("452 Transfer aborted. No space left on device")

        ftp = FailingUpload({"/fastdl/css/maps": []})
        app.AsyncFunc.Compress(
            ftp, (str(source), "/fastdl/css/maps/a.bsp.bz2", str(tmp_path))
        )

        assert ftp.closed is True
        assert ftp.deleted == []
        assert len(cleanup.deleted) == 1 and ".part-" in cleanup.deleted[0]

    def test_temporary_directory_is_cleaned_up(
        self, config: Dict[str, Any], tmp_path: Any, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(app, "commonprefix_ftp", "/fastdl", raising=False)
        source = tmp_path / "a.bsp"
        source.write_bytes(b"map data")
        staging = tmp_path / "staging"
        staging.mkdir()
        monkeypatch.setenv("TMPDIR", str(staging))

        ftp = FakeFTP({"/fastdl/css/maps": []})
        app.AsyncFunc.Compress(
            ftp, (str(source), "/fastdl/css/maps/a.bsp.bz2", str(tmp_path))
        )
        assert list(staging.iterdir()) == []


class FailingUpload(FakeFTP):
    """An FTP host whose disk is full: every STOR is refused."""

    def storbinary(self, command: str, handle: Any) -> None:
        raise ftplib.error_temp("452 Transfer aborted. No space left on device")


class TestUploadRetry:
    """
    A failed upload was logged as "(Skipping)" and never tried again, so an
    asset stayed missing from the fastdl host until the process restarted --
    for example every map added while the host's disk was full.
    """

    @pytest.fixture
    def timers(self, monkeypatch: pytest.MonkeyPatch) -> list:
        """Record retry timers instead of starting real threads."""
        created: list = []

        class RecordingTimer:
            def __init__(
                self, interval: float, function: Any, args: tuple = ()
            ) -> None:
                self.interval = interval
                self.function = function
                self.args = args
                self.daemon = False
                created.append(self)

            def start(self) -> None:
                pass

        monkeypatch.setattr(app.threading, "Timer", RecordingTimer)
        monkeypatch.setattr(
            app.FTPHelper, "GetConnection", staticmethod(lambda: FakeFTP())
        )
        monkeypatch.setattr(app, "commonprefix_ftp", "/fastdl", raising=False)
        return created

    def test_failed_upload_is_retried_after_a_delay(
        self,
        config: Dict[str, Any],
        jobs: queue.Queue,
        timers: list,
        tmp_path: Any,
    ) -> None:
        source = tmp_path / "a.bsp"
        source.write_bytes(b"map data")
        ftp = FailingUpload({"/fastdl/css/maps": []})

        app.AsyncFunc.Compress(
            ftp, (str(source), "/fastdl/css/maps/a.bsp.bz2", str(tmp_path))
        )

        assert len(timers) == 1
        assert timers[0].interval == config["upload_retry_delay_seconds"]
        assert timers[0].daemon is True
        assert jobs.empty()

        timers[0].function(*timers[0].args)
        queued = drain(jobs)
        assert [name for name, _ in queued] == ["Compress"]
        assert queued[0][1] == (
            str(source),
            "/fastdl/css/maps/a.bsp.bz2",
            str(tmp_path),
            1,
        )

    def test_each_retry_waits_longer(
        self, config: Dict[str, Any], jobs: queue.Queue, timers: list, tmp_path: Any
    ) -> None:
        source = tmp_path / "a.bsp"
        source.write_bytes(b"map data")
        ftp = FailingUpload({"/fastdl/css/maps": []})

        app.AsyncFunc.Compress(
            ftp, (str(source), "/fastdl/css/maps/a.bsp.bz2", str(tmp_path), 2)
        )

        assert timers[0].interval == 3 * config["upload_retry_delay_seconds"]

    def test_gives_up_once_the_budget_is_spent(
        self,
        config: Dict[str, Any],
        jobs: queue.Queue,
        timers: list,
        tmp_path: Any,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        source = tmp_path / "a.bsp"
        source.write_bytes(b"map data")
        ftp = FailingUpload({"/fastdl/css/maps": []})

        app.AsyncFunc.Compress(
            ftp,
            (
                str(source),
                "/fastdl/css/maps/a.bsp.bz2",
                str(tmp_path),
                config["upload_retries"],
            ),
        )

        assert timers == []
        assert "Giving up on a.bsp" in caplog.text

    def test_retries_can_be_disabled(
        self, config: Dict[str, Any], jobs: queue.Queue, timers: list, tmp_path: Any
    ) -> None:
        config["upload_retries"] = 0
        source = tmp_path / "a.bsp"
        source.write_bytes(b"map data")
        ftp = FailingUpload({"/fastdl/css/maps": []})

        app.AsyncFunc.Compress(
            ftp, (str(source), "/fastdl/css/maps/a.bsp.bz2", str(tmp_path))
        )

        assert timers == []

    def test_retry_of_a_removed_file_is_dropped(
        self, config: Dict[str, Any], jobs: queue.Queue, timers: list, tmp_path: Any
    ) -> None:
        ftp = FakeFTP({"/fastdl/css/maps": []})

        app.AsyncFunc.Compress(
            ftp,
            (
                str(tmp_path / "gone.bsp"),
                "/fastdl/css/maps/gone.bsp.bz2",
                str(tmp_path),
                1,
            ),
        )

        assert ftp.stored == []
        assert timers == []

    def test_retry_uploads_once_the_host_recovers(
        self, config: Dict[str, Any], jobs: queue.Queue, timers: list, tmp_path: Any
    ) -> None:
        source = tmp_path / "a.bsp"
        source.write_bytes(b"map data")
        ftp = FakeFTP({"/fastdl/css/maps": []})

        app.AsyncFunc.Compress(
            ftp, (str(source), "/fastdl/css/maps/a.bsp.bz2", str(tmp_path), 1)
        )

        assert len(ftp.stored) == 1
        assert ftp.renamed == [(ftp.stored[0], "/fastdl/css/maps/a.bsp.bz2")]
        assert timers == []

    def test_no_retry_is_queued_after_a_fatal_error(
        self, config: Dict[str, Any], jobs: queue.Queue, timers: list, tmp_path: Any
    ) -> None:
        source = tmp_path / "a.bsp"
        source.write_bytes(b"map data")
        ftp = FailingUpload({"/fastdl/css/maps": []})

        app.AsyncFunc.Compress(
            ftp, (str(source), "/fastdl/css/maps/a.bsp.bz2", str(tmp_path))
        )
        app.fatal_error.set()
        try:
            timers[0].function(*timers[0].args)
        finally:
            app.fatal_error.clear()

        assert jobs.empty()


class TestVanishedSource:
    """
    A file renamed or removed between its event and its compression raised
    FileNotFoundError out of Compress, and the worker logged a full traceback.
    """

    def test_missing_source_is_skipped_quietly(
        self,
        config: Dict[str, Any],
        tmp_path: Any,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        monkeypatch.setattr(app, "commonprefix_ftp", "/fastdl", raising=False)
        ftp = FakeFTP({"/fastdl/css/maps": []})
        app.AsyncFunc.Compress(
            ftp,
            (
                str(tmp_path / "copy.bsp"),
                "/fastdl/css/maps/copy.bsp.bz2",
                str(tmp_path),
            ),
        )
        assert ftp.stored == []
        assert "copy.bsp is gone, upload dropped" in caplog.text

    def test_source_removed_while_compressing_is_skipped(
        self,
        config: Dict[str, Any],
        tmp_path: Any,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        monkeypatch.setattr(app, "commonprefix_ftp", "/fastdl", raising=False)
        source = tmp_path / "a.bsp"
        source.write_bytes(b"map data")
        real_open = open

        def vanish(path: Any, *args: Any, **kwargs: Any) -> Any:
            if str(path) == str(source):
                raise FileNotFoundError(path)
            return real_open(path, *args, **kwargs)

        monkeypatch.setattr("builtins.open", vanish)
        ftp = FakeFTP({"/fastdl/css/maps": []})
        app.AsyncFunc.Compress(
            ftp, (str(source), "/fastdl/css/maps/a.bsp.bz2", str(tmp_path))
        )
        assert ftp.stored == []
        assert "a.bsp is gone, upload dropped" in caplog.text


class TestMove:
    def test_renames_the_remote_archive(
        self, config: Dict[str, Any], jobs: queue.Queue
    ) -> None:
        ftp = FakeFTP({"/fastdl/css/maps": []})
        app.AsyncFunc.Move(
            ftp,
            (
                "/fastdl/css/maps/a.bsp.bz2",
                "/fastdl/css/maps/b.bsp.bz2",
                "/srv/b.bsp",
                "/srv",
            ),
        )
        assert ftp.renamed == [
            ("/fastdl/css/maps/a.bsp.bz2", "/fastdl/css/maps/b.bsp.bz2")
        ]
        assert jobs.empty()

    def test_file_renamed_before_its_upload_is_uploaded(
        self, config: Dict[str, Any], jobs: queue.Queue
    ) -> None:
        """
        "ze_map copy.bsp" renamed to "ze_map.bsp" before its upload ran: the
        remote rename failed with 550 and ze_map.bsp was never uploaded.
        """

        class NotUploaded(FakeFTP):
            def rename(self, source: str, dest: str) -> None:
                raise ftplib.error_perm("550 No such file or directory.")

        app.AsyncFunc.Move(
            NotUploaded({"/fastdl/css/maps": []}),
            (
                "/fastdl/css/maps/ze_map copy.bsp.bz2",
                "/fastdl/css/maps/ze_map.bsp.bz2",
                "/srv/css/maps/ze_map.bsp",
                "/srv/css",
            ),
        )
        queued = drain(jobs)
        assert queued == [
            (
                "Compress",
                (
                    "/srv/css/maps/ze_map.bsp",
                    "/fastdl/css/maps/ze_map.bsp.bz2",
                    "/srv/css",
                ),
            )
        ]

    def test_directory_rename_errors_are_raised(
        self, config: Dict[str, Any], jobs: queue.Queue
    ) -> None:
        class NotUploaded(FakeFTP):
            def rename(self, source: str, dest: str) -> None:
                raise ftplib.error_perm("550 No such file or directory.")

        with pytest.raises(ftplib.error_perm):
            app.AsyncFunc.Move(
                NotUploaded({"/fastdl/css": []}),
                ("/fastdl/css/old", "/fastdl/css/new"),
            )


class TestStartupScanOfBusyFiles:
    """
    The startup scan uploaded every file missing remotely at once, including a
    demo still being recorded, which after_upload then deleted.
    """

    def test_recently_written_file_is_checked_again_later(
        self,
        config: Dict[str, Any],
        jobs: queue.Queue,
        tmp_path: Any,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        timers: list = []

        class RecordingTimer:
            def __init__(
                self, interval: float, function: Any, args: tuple = ()
            ) -> None:
                self.interval, self.function, self.args = interval, function, args
                self.daemon = False
                timers.append(self)

            def start(self) -> None:
                pass

        monkeypatch.setattr(app.threading, "Timer", RecordingTimer)
        config["created_grace_seconds"] = 300
        demo = tmp_path / "auto-test.dem"
        demo.write_bytes(b"recording")

        app.AsyncFunc.CheckFileAdd(
            FakeFTP(), (str(demo), str(tmp_path), "/fastdl/css/demos/auto-test.dem.bz2")
        )

        assert jobs.empty()
        assert len(timers) == 1 and 299 <= timers[0].interval <= 300
        timers[0].function(*timers[0].args)
        assert [name for name, _ in drain(jobs)] == ["CheckFileAdd"]

    def test_deferred_check_of_a_file_gone_since_is_dropped(
        self, config: Dict[str, Any], jobs: queue.Queue, tmp_path: Any
    ) -> None:
        # Uploaded on close and deleted by after_upload before the check ran.
        app.AsyncFunc.CheckFileAdd(
            FakeFTP(),
            (
                str(tmp_path / "gone.dem"),
                str(tmp_path),
                "/fastdl/css/demos/gone.dem.bz2",
            ),
        )
        assert jobs.empty()

    def test_quiet_file_is_uploaded(
        self, config: Dict[str, Any], jobs: queue.Queue, tmp_path: Any
    ) -> None:
        import os

        config["created_grace_seconds"] = 300
        demo = tmp_path / "auto-old.dem"
        demo.write_bytes(b"finished")
        old = demo.stat().st_mtime - 600
        os.utime(demo, (old, old))

        app.AsyncFunc.CheckFileAdd(
            FakeFTP(), (str(demo), str(tmp_path), "/fastdl/css/demos/auto-old.dem.bz2")
        )

        assert [name for name, _ in drain(jobs)] == ["Compress"]


class TestMakedirs:
    def test_creates_the_base_folder_of_ftp_path(
        self, config: Dict[str, Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """
        The first component under commonprefix_ftp was assumed to exist, so a
        new server's /fastdl/css_new was never created and every upload to it
        failed.
        """
        monkeypatch.setattr(app, "commonprefix_ftp", "/fastdl", raising=False)
        ftp = FakeFTP()
        app.FTPHelper.makedirs(ftp, "/fastdl/css_new/sound/quake")
        assert ftp.made_dirs == [
            "/fastdl",
            "/fastdl/css_new",
            "/fastdl/css_new/sound",
            "/fastdl/css_new/sound/quake",
        ]

    def test_existing_folders_are_ignored(
        self, config: Dict[str, Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(app, "commonprefix_ftp", "/fastdl", raising=False)

        class ExistingTree(FakeFTP):
            def mkd(self, path: str) -> None:
                if path in ("/fastdl", "/fastdl/css"):
                    raise ftplib.error_perm("550 Directory already exists")
                super().mkd(path)

        ftp = ExistingTree()
        app.FTPHelper.makedirs(ftp, "/fastdl/css/maps")
        assert ftp.made_dirs == ["/fastdl/css/maps"]

    def test_other_errors_are_raised(
        self, config: Dict[str, Any], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(app, "commonprefix_ftp", "/fastdl", raising=False)

        class NoPermission(FakeFTP):
            def mkd(self, path: str) -> None:
                raise ftplib.error_perm("553 Permission denied")

        with pytest.raises(ftplib.error_perm):
            app.FTPHelper.makedirs(NoPermission(), "/fastdl/css/maps")


class TestDelete:
    def test_file_uses_dele(self, config: Dict[str, Any]) -> None:
        ftp = FakeFTP()
        app.AsyncFunc.Delete(ftp, ("/fastdl/css/maps/a.bsp.bz2", False))
        assert ftp.deleted == ["/fastdl/css/maps/a.bsp.bz2"]
        assert ftp.removed_dirs == []

    def test_directory_uses_rmd(self, config: Dict[str, Any]) -> None:
        # ftp.delete() fails with 550 on a directory, and the error was
        # swallowed, so remote trees were orphaned forever.
        ftp = FakeFTP({"/fastdl/css/maps": []})
        app.AsyncFunc.Delete(ftp, ("/fastdl/css/maps", True))
        assert ftp.removed_dirs == ["/fastdl/css/maps"]
