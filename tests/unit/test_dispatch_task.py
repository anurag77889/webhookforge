"""Unit tests for app.tasks.dispatch (dispatch_event task)."""

import uuid
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

from app.database import SyncSessionFactory
from app.models.event import Event
from app.models.outbox import OutboxRecord
from app.models.subscription import Subscription
from app.tasks.dispatch import dispatch_event, sweep_undispatched_outbox


def _setup_event_and_outbox(event_type: str = "order.created"):
    evt_id = uuid.uuid4()
    event = Event(
        id=evt_id,
        idempotency_key=f"idemp-{evt_id}",
        event_type=event_type,
        payload={"item": "book"},
    )
    outbox = OutboxRecord(
        id=uuid.uuid4(),
        event_id=evt_id,
        topic="event.received",
        payload={"event_id": str(evt_id), "event_type": event_type},
        dispatch_attempts=0,
    )
    with SyncSessionFactory.begin() as session:
        session.add(event)
        session.add(outbox)
    return str(evt_id)


class TestDispatchEventTask:
    @patch("app.tasks.deliver.deliver_webhook.delay")
    def test_dispatch_event_success_enqueues_deliveries(self, mock_deliver_delay):
        unique_type = f"order.created.{uuid.uuid4().hex[:8]}"
        evt_id = _setup_event_and_outbox(unique_type)

        sub1_id = uuid.uuid4()
        sub2_id = uuid.uuid4()
        sub3_inactive_id = uuid.uuid4()
        sub4_other_type_id = uuid.uuid4()

        sub1 = Subscription(
            id=sub1_id,
            endpoint_url="https://sub1.test/wh",
            event_types=[unique_type, "order.cancelled"],
            secret="sec1",
            active=True,
        )
        sub2 = Subscription(
            id=sub2_id,
            endpoint_url="https://sub2.test/wh",
            event_types=[unique_type],
            secret="sec2",
            active=True,
        )
        sub3 = Subscription(
            id=sub3_inactive_id,
            endpoint_url="https://sub3.test/wh",
            event_types=[unique_type],
            secret="sec3",
            active=False,
        )
        sub4 = Subscription(
            id=sub4_other_type_id,
            endpoint_url="https://sub4.test/wh",
            event_types=["user.signup"],
            secret="sec4",
            active=True,
        )

        with SyncSessionFactory.begin() as session:
            session.add_all([sub1, sub2, sub3, sub4])

        try:
            queued_count = dispatch_event(evt_id)

            assert queued_count == 2
            assert mock_deliver_delay.call_count == 2
            called_subs = {call[0][1] for call in mock_deliver_delay.call_args_list}
            assert called_subs == {str(sub1_id), str(sub2_id)}

            # Verify outbox record updated
            with SyncSessionFactory() as session:
                outbox = session.query(OutboxRecord).filter_by(event_id=uuid.UUID(evt_id)).first()
                assert outbox.dispatch_attempts == 1
                assert outbox.dispatched_at is not None
        finally:
            with SyncSessionFactory.begin() as session:
                session.query(Subscription).filter(Subscription.id.in_([sub1_id, sub2_id, sub3_inactive_id, sub4_other_type_id])).delete(synchronize_session=False)
                session.query(OutboxRecord).filter_by(event_id=uuid.UUID(evt_id)).delete()
                session.query(Event).filter_by(id=uuid.UUID(evt_id)).delete()

    def test_dispatch_event_already_dispatched_returns_zero(self):
        unique_type = f"user.login.{uuid.uuid4().hex[:8]}"
        evt_id = _setup_event_and_outbox(unique_type)
        with SyncSessionFactory.begin() as session:
            outbox = session.query(OutboxRecord).filter_by(event_id=uuid.UUID(evt_id)).first()
            outbox.dispatched_at = datetime.now(UTC)

        try:
            with patch("app.tasks.deliver.deliver_webhook.delay") as mock_deliver_delay:
                result = dispatch_event(evt_id)

            assert result == 0
            mock_deliver_delay.assert_not_called()
        finally:
            with SyncSessionFactory.begin() as session:
                session.query(OutboxRecord).filter_by(event_id=uuid.UUID(evt_id)).delete()
                session.query(Event).filter_by(id=uuid.UUID(evt_id)).delete()

    def test_dispatch_event_nonexistent_outbox_returns_zero(self):
        fake_id = str(uuid.uuid4())
        with patch("app.tasks.deliver.deliver_webhook.delay") as mock_deliver_delay:
            result = dispatch_event(fake_id)

        assert result == 0
        mock_deliver_delay.assert_not_called()

    def test_sweep_undispatched_outbox_enqueues_only_stale_pending(self):
        stale_evt_id = _setup_event_and_outbox("sweep.stale")
        fresh_evt_id = _setup_event_and_outbox("sweep.fresh")
        done_evt_id = _setup_event_and_outbox("sweep.done")

        now = datetime.now(UTC)
        with SyncSessionFactory.begin() as session:
            stale = session.query(OutboxRecord).filter_by(event_id=uuid.UUID(stale_evt_id)).one()
            stale.created_at = now - timedelta(seconds=60)
            done = session.query(OutboxRecord).filter_by(event_id=uuid.UUID(done_evt_id)).one()
            done.created_at = now - timedelta(seconds=60)
            done.dispatched_at = now

        try:
            with patch("app.tasks.dispatch.dispatch_event.delay") as mock_delay:
                count = sweep_undispatched_outbox(min_age_seconds=10)

            assert count >= 1
            enqueued_ids = {call.args[0] for call in mock_delay.call_args_list}
            assert stale_evt_id in enqueued_ids
            assert fresh_evt_id not in enqueued_ids
            assert done_evt_id not in enqueued_ids
        finally:
            ids = [uuid.UUID(stale_evt_id), uuid.UUID(fresh_evt_id), uuid.UUID(done_evt_id)]
            with SyncSessionFactory.begin() as session:
                session.query(OutboxRecord).filter(OutboxRecord.event_id.in_(ids)).delete(synchronize_session=False)
                session.query(Event).filter(Event.id.in_(ids)).delete(synchronize_session=False)

    def test_sweep_undispatched_outbox_twice(self):
        evt_id = _setup_event_and_outbox("sweep.lease")
        now = datetime.now(UTC)
        with SyncSessionFactory.begin() as session:
            row = session.query(OutboxRecord).filter_by(event_id=uuid.UUID(evt_id)).one()
            row.created_at = now - timedelta(seconds=60)

        try:
            with patch("app.tasks.dispatch.dispatch_event.delay") as mock_delay:
                first = sweep_undispatched_outbox(min_age_seconds=10, lease_seconds=60)
                second = sweep_undispatched_outbox(min_age_seconds=10, lease_seconds=60)

            assert first >= 1
            assert second == 0
            enqueued_ids = [call.args[0] for call in mock_delay.call_args_list]
            assert enqueued_ids.count(evt_id) == 1

            # Expire the lease -> next sweep must pick it up again.
            with SyncSessionFactory.begin() as session:
                row = session.query(OutboxRecord).filter_by(event_id=uuid.UUID(evt_id)).one()
                row.next_attempt_at = now - timedelta(seconds=1)

            with patch("app.tasks.dispatch.dispatch_event.delay") as mock_delay:
                third = sweep_undispatched_outbox(min_age_seconds=10, lease_seconds=60)

            assert third == 1
            assert [call.args[0] for call in mock_delay.call_args_list] == [evt_id]
        finally:
            with SyncSessionFactory.begin() as session:
                session.query(OutboxRecord).filter_by(event_id=uuid.UUID(evt_id)).delete()
                session.query(Event).filter_by(id=uuid.UUID(evt_id)).delete()

    def test_sweep_undispatched_outbox_skips_poison_pills(self):
        poison1 = _setup_event_and_outbox("sweep.poison1")
        poison2 = _setup_event_and_outbox("sweep.poison2")
        healthy = _setup_event_and_outbox("sweep.healthy")
        now = datetime.now(UTC)

        with SyncSessionFactory.begin() as session:
            for eid, age in ((poison1, 120), (poison2, 110)):
                row = session.query(OutboxRecord).filter_by(event_id=uuid.UUID(eid)).one()
                row.created_at = now - timedelta(seconds=age)
                row.dispatch_attempts = 5
            healthy_row = session.query(OutboxRecord).filter_by(event_id=uuid.UUID(healthy)).one()
            healthy_row.created_at = now - timedelta(seconds=30)

        try:
            with patch("app.tasks.dispatch.dispatch_event.delay") as mock_delay:
                count = sweep_undispatched_outbox(batch_size=2, min_age_seconds=10, max_attempts=5)

            assert count >= 1
            enqueued_ids = [call.args[0] for call in mock_delay.call_args_list]
            assert healthy in enqueued_ids
            assert poison1 not in enqueued_ids
            assert poison2 not in enqueued_ids

            with SyncSessionFactory() as session:
                healthy_row = session.query(OutboxRecord).filter_by(event_id=uuid.UUID(healthy)).one()
                assert healthy_row.dispatch_attempts == 1
        finally:
            ids = [uuid.UUID(poison1), uuid.UUID(poison2), uuid.UUID(healthy)]
            with SyncSessionFactory.begin() as session:
                session.query(OutboxRecord).filter(OutboxRecord.event_id.in_(ids)).delete(synchronize_session=False)
                session.query(Event).filter(Event.id.in_(ids)).delete(synchronize_session=False)
