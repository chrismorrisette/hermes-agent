from unittest.mock import MagicMock

from cron.slack_progress import CronSlackProgress, _SlackRoute


def _progress(delay=60):
    loop = MagicMock()
    loop.is_running.return_value = True
    progress = CronSlackProgress(
        {"id": "job-1", "execution_id": "run-1", "name": "Daily briefing"},
        adapters={"slack": object()}, loop=loop, enabled=True, delay_seconds=delay)
    route = _SlackRoute(object(), "C123", {"notify": False}, "cron:run-1")
    progress._resolve_routes = MagicMock(return_value=[route])
    progress._send_status = MagicMock(return_value=True)
    return progress, route


def test_fast_job_finishes_without_posting_progress():
    progress, _route = _progress()
    progress.start()
    progress.finish(status="completed")
    progress._send_status.assert_not_called()


def test_running_message_is_edited_to_success():
    progress, route = _progress(delay=0)
    progress.start()
    progress._timer.join(timeout=1)
    progress.finish(status="completed")
    assert progress._send_status.call_args_list == [
        ((route, "⏳ *Daily briefing* is running…"),),
        ((route, "✅ *Daily briefing* finished."),),
    ]


def test_failure_status_does_not_leak_raw_error():
    progress, _route = _progress(delay=0)
    progress.start()
    progress._timer.join(timeout=1)
    progress.finish(status="failed", error="secret API key was rejected")
    final_text = progress._send_status.call_args_list[-1].args[1]
    assert final_text == "❌ *Daily briefing* failed. See the job notice for details."
    assert "secret" not in final_text
