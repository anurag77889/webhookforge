"""Unit tests for app.tasks.deliver (deliver_webhook task).

These tests deliberately do NOT mock ``Task.retry``. Celery's real retry
semantics decide when the dead-letter path runs: once retries are exhausted,
``retry(exc=...)`` re-raises ``exc`` rather than ``MaxRetriesExceededError``.
Eager ``apply()`` with ``throw=False`` executes the full retry chain inline,
so a single call exercises every attempt through to the DLQ.
"""

import uuid
from unittest.mock import MagicMock, patch

import httpx
import pytest
from celery.exceptions import Retry

from app.services.delivery import DeliveryTargetMissingError, SubscriptionInactiveError
from app.services.egress import EgressResolutionError, EgressValidationError
from app.tasks.deliver import deliver_webhook

# Documented policy: four retries plus the initial attempt = five attempts.
MAX_RETRIES = 4
TOTAL_ATTEMPTS = MAX_RETRIES + 1


@pytest.fixture(autouse=True)
def fixed_retry_policy(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin the policy so tests don't depend on a local .env override."""
    monkeypatch.setattr(deliver_webhook, "max_retries", MAX_RETRIES)
    monkeypatch.setattr("app.tasks.deliver.validate_egress_url", lambda *_args, **_kwargs: None)
    monkeypatch.setattr("app.tasks.deliver.is_subscription_active", lambda *_args: True)


@pytest.fixture
def mock_delivery_services():
    with patch("app.tasks.deliver.build_signed_request") as mock_build, \
         patch("app.tasks.deliver.record_attempt") as mock_record, \
         patch("app.tasks.deliver.publish_status_update") as mock_publish, \
         patch("app.tasks.deliver.move_to_dlq") as mock_dlq, \
         patch("app.tasks.deliver.backoff_seconds") as mock_backoff:

        mock_build.return_value = (
            "https://subscriber.test/webhook",
            {"Content-Type": "application/json", "X-Webhook-Signature": "sig"},
            b'{"event_id": "123"}',
        )
        attempt_ids: list[uuid.UUID] = []

        def _record(*_args, **_kwargs) -> uuid.UUID:
            attempt_ids.append(uuid.uuid4())
            return attempt_ids[-1]

        mock_record.side_effect = _record
        mock_backoff.return_value = 5
        yield {
            "build": mock_build,
            "record": mock_record,
            "publish": mock_publish,
            "dlq": mock_dlq,
            "backoff": mock_backoff,
            "attempt_ids": attempt_ids,
        }


def _response(status_code: int, text: str) -> MagicMock:
    response = MagicMock(spec=httpx.Response)
    response.is_success = 200 <= status_code < 300
    response.status_code = status_code
    response.text = text
    response.request = MagicMock(spec=httpx.Request)
    return response


class TestDeliverWebhookTask:
    def test_delivery_success_200(self, mock_delivery_services):
        with patch("httpx.Client.post", return_value=_response(200, '{"received": true}')):
            deliver_webhook.apply(args=["evt-1", "sub-1"], retries=0, throw=True)

        mock_delivery_services["record"].assert_called_once_with(
            "evt-1",
            "sub-1",
            attempt_number=1,
            status="success",
            response_code=200,
            response_body='{"received": true}',
        )
        mock_delivery_services["publish"].assert_called_once_with(
            "evt-1",
            "sub-1",
            "success",
            response_code=200,
            attempt_number=1,
        )
        mock_delivery_services["dlq"].assert_not_called()

    def test_delivery_non_2xx_schedules_retry(self, mock_delivery_services):
        with patch("httpx.Client.post", return_value=_response(500, "Internal Server Error")):
            with pytest.raises(Retry) as retry:
                deliver_webhook.apply(args=["evt-1", "sub-1"], retries=1, throw=True)

        assert retry.value.when == 5
        mock_delivery_services["backoff"].assert_called_once_with(1)
        mock_delivery_services["record"].assert_called_once_with(
            "evt-1",
            "sub-1",
            attempt_number=2,
            status="failed",
            response_code=500,
            response_body="Internal Server Error",
            error_detail="HTTP 500: Internal Server Error",
        )
        mock_delivery_services["publish"].assert_called_once_with(
            "evt-1",
            "sub-1",
            "failed",
            response_code=500,
            attempt_number=2,
        )
        mock_delivery_services["dlq"].assert_not_called()

    def test_delivery_network_error_schedules_retry(self, mock_delivery_services):
        with patch("httpx.Client.post", side_effect=httpx.ConnectError("Connection refused")):
            with pytest.raises(Retry):
                deliver_webhook.apply(args=["evt-1", "sub-1"], retries=0, throw=True)

        mock_delivery_services["record"].assert_called_once_with(
            "evt-1",
            "sub-1",
            attempt_number=1,
            status="failed",
            response_code=None,
            response_body=None,
            error_detail="Connection refused",
        )
        mock_delivery_services["dlq"].assert_not_called()

    def test_final_attempt_failure_dead_letters_instead_of_raising(self, mock_delivery_services):
        """On the last allowed attempt the task must DLQ, not re-raise the HTTP error."""
        with patch("httpx.Client.post", return_value=_response(503, "Service Unavailable")):
            deliver_webhook.apply(args=["evt-1", "sub-1"], retries=MAX_RETRIES, throw=True)

        final_attempt_id = mock_delivery_services["attempt_ids"][-1]
        mock_delivery_services["dlq"].assert_called_once_with(
            "evt-1",
            "sub-1",
            reason="HTTP 503: Service Unavailable",
            final_attempt_id=final_attempt_id,
        )
        # The failed final attempt is recorded once with its response data;
        # it is not overwritten by a second, data-less "dead_lettered" row.
        statuses = [c.kwargs["status"] for c in mock_delivery_services["record"].call_args_list]
        assert statuses == ["failed"]
        mock_delivery_services["publish"].assert_called_with(
            "evt-1",
            "sub-1",
            "dead_lettered",
            response_code=503,
            attempt_number=TOTAL_ATTEMPTS,
        )

    @pytest.mark.parametrize(
        "post_kwargs, expected_reason",
        [
            ({"return_value": _response(500, "boom")}, "HTTP 500: boom"),
            ({"side_effect": httpx.ConnectError("Connection refused")}, "Connection refused"),
            ({"side_effect": httpx.ReadTimeout("timed out")}, "timed out"),
        ],
        ids=["http-500", "connect-error", "read-timeout"],
    )
    def test_persistent_failure_runs_full_retry_chain_then_dead_letters(
        self, mock_delivery_services, post_kwargs, expected_reason
    ):
        with patch("httpx.Client.post", **post_kwargs) as mock_post:
            result = deliver_webhook.apply(args=["evt-1", "sub-1"], retries=0, throw=False)

        assert result.successful(), result.result
        assert mock_post.call_count == TOTAL_ATTEMPTS
        attempt_numbers = [
            c.kwargs["attempt_number"] for c in mock_delivery_services["record"].call_args_list
        ]
        assert attempt_numbers == list(range(1, TOTAL_ATTEMPTS + 1))
        assert [c.args[0] for c in mock_delivery_services["backoff"].call_args_list] == list(
            range(MAX_RETRIES)
        )
        mock_delivery_services["dlq"].assert_called_once_with(
            "evt-1",
            "sub-1",
            reason=expected_reason,
            final_attempt_id=mock_delivery_services["attempt_ids"][-1],
        )

    def test_recovery_before_limit_does_not_dead_letter(self, mock_delivery_services):
        responses = [_response(502, "bad gateway"), _response(502, "bad gateway"), _response(200, "ok")]
        with patch("httpx.Client.post", side_effect=responses) as mock_post:
            result = deliver_webhook.apply(args=["evt-1", "sub-1"], retries=0, throw=False)

        assert result.successful()
        assert mock_post.call_count == 3
        statuses = [c.kwargs["status"] for c in mock_delivery_services["record"].call_args_list]
        assert statuses == ["failed", "failed", "success"]
        mock_delivery_services["dlq"].assert_not_called()

    @pytest.mark.parametrize(
        "exc",
        [
            DeliveryTargetMissingError("Subscription sub-1 not found"),
            SubscriptionInactiveError("Subscription sub-1 is inactive"),
        ],
        ids=["missing-target", "inactive-subscription"],
    )
    def test_skips_missing_or_inactive_target_without_retry_or_dlq(
        self, mock_delivery_services, exc
    ):
        mock_delivery_services["build"].side_effect = exc
        with patch("httpx.Client.post") as mock_post:
            deliver_webhook.apply(args=["evt-1", "sub-1"], retries=0, throw=True)

        mock_post.assert_not_called()
        mock_delivery_services["record"].assert_not_called()
        mock_delivery_services["publish"].assert_called_once_with(
            "evt-1",
            "sub-1",
            "skipped",
            attempt_number=1,
        )
        mock_delivery_services["dlq"].assert_not_called()

    def test_skips_when_subscription_deactivated_after_egress_check(
        self, mock_delivery_services, monkeypatch: pytest.MonkeyPatch
    ):
        monkeypatch.setattr("app.tasks.deliver.is_subscription_active", lambda *_args: False)
        with patch("httpx.Client.post") as mock_post:
            deliver_webhook.apply(args=["evt-1", "sub-1"], retries=0, throw=True)

        mock_post.assert_not_called()
        mock_delivery_services["record"].assert_not_called()
        mock_delivery_services["publish"].assert_called_once_with(
            "evt-1",
            "sub-1",
            "skipped",
            attempt_number=1,
        )
        mock_delivery_services["dlq"].assert_not_called()

    def test_blocked_egress_dead_letters_immediately_without_http_post(
        self, mock_delivery_services, monkeypatch: pytest.MonkeyPatch
    ):
        monkeypatch.setattr(
            "app.tasks.deliver.validate_egress_url",
            MagicMock(side_effect=EgressValidationError("disallowed IP 127.0.0.1")),
        )
        with patch("httpx.Client.post") as mock_post:
            deliver_webhook.apply(args=["evt-1", "sub-1"], retries=0, throw=True)

        mock_post.assert_not_called()
        mock_delivery_services["dlq"].assert_called_once()
        assert "disallowed IP" in mock_delivery_services["dlq"].call_args.kwargs["reason"]

    def test_dns_resolution_error_schedules_retry_without_dlq(
        self, mock_delivery_services, monkeypatch: pytest.MonkeyPatch
    ):
        monkeypatch.setattr(
            "app.tasks.deliver.validate_egress_url",
            MagicMock(side_effect=EgressResolutionError("Temporary failure in name resolution")),
        )
        with patch("httpx.Client.post") as mock_post:
            with pytest.raises(Retry):
                deliver_webhook.apply(args=["evt-1", "sub-1"], retries=0, throw=True)

        mock_post.assert_not_called()
        mock_delivery_services["record"].assert_called_once_with(
            "evt-1",
            "sub-1",
            attempt_number=1,
            status="failed",
            response_code=None,
            response_body=None,
            error_detail="Temporary failure in name resolution",
        )
        mock_delivery_services["publish"].assert_called_once_with(
            "evt-1",
            "sub-1",
            "failed",
            response_code=None,
            attempt_number=1,
        )
        mock_delivery_services["dlq"].assert_not_called()

    def test_replay_attempt_offset_continues_attempt_numbering(self, mock_delivery_services):
        responses = [_response(502, "bad gateway"), _response(200, "ok")]
        with patch("httpx.Client.post", side_effect=responses):
            result = deliver_webhook.apply(args=["evt-1", "sub-1", 5], retries=0, throw=False)

        assert result.successful()
        attempt_numbers = [
            c.kwargs["attempt_number"] for c in mock_delivery_services["record"].call_args_list
        ]
        assert attempt_numbers == [6, 7]
        statuses = [c.kwargs["status"] for c in mock_delivery_services["record"].call_args_list]
        assert statuses == ["failed", "success"]
        mock_delivery_services["dlq"].assert_not_called()