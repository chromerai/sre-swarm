"""
Integration tests for sre_shared.db.models.

Requires a running Postgres (`make dev`). Fixtures (db_session, incident)
come from integration/conftest.py.
"""

from __future__ import annotations

import uuid
from datetime import datetime

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError, StatementError

from sre_shared.db.models import (
    AuditLog,
    DetectionMode,
    Incident,
    IncidentState,
    RemediationState,
    TimelineEvent
)

# ---------------------------------------------------------------------------
# Incident — DB-enforced constraints (NOT run by default — needs a real
# session). Un-skip once a DB session fixture exists.
# ---------------------------------------------------------------------------

class TestIncidentPersistence:
    """Behavior only the database layer enforces: defaults, constraints."""

    # --- defaults ---

    async def test_defaults_populate_on_flush(self, db_session):
        inc = Incident(detection_mode=DetectionMode.FULL)
        db_session.add(inc)
        await db_session.flush()

        assert type(inc.id) is uuid.UUID
        assert inc.status == IncidentState.DETECTING
        assert isinstance(inc.detected_at, datetime)
        assert isinstance(inc.updated_at, datetime)
        assert inc.resolved_at is None
        assert inc.closed_at is None

    # --- diagnosis_confidence CheckConstraint (0-100) ---

    @pytest.mark.parametrize("bad_value", [-1, -10, 101, 150])
    async def test_diagnosis_confidence_rejects_out_of_range(
        self, db_session, bad_value
    ):
        db_session.add(
            Incident(detection_mode=DetectionMode.FULL,
                     diagnosis_confidence=bad_value)
        )
        with pytest.raises(IntegrityError):
            await db_session.flush()

    @pytest.mark.parametrize("ok_value", [0, 50, 100, None])
    async def test_diagnosis_confidence_accepts_valid_range(
        self, db_session, ok_value
    ):
        db_session.add(
            Incident(detection_mode=DetectionMode.FULL,
                     diagnosis_confidence=ok_value)
        )
        await db_session.flush()  # must not raise

    async def test_check_constraint_exists_in_database(self, db_session):
        result = await db_session.execute(text(
            """
            SELECT conname, pg_get_constraintdef(oid) AS definition
            FROM pg_constraint
            WHERE conrelid = 'incidents'::regclass AND contype = 'c'
            """
        ))

        rows = {r.conname: r.definition for r in result.fetchall()}

        name = 'ck_incidents_diagnosis_confidence_range'
        assert name in rows
        assert ">= 0" in rows[name]
        assert "<= 100" in rows[name]

    async def test_missing_detection_mode_rejected(self, db_session):
        db_session.add(Incident())
        with pytest.raises(IntegrityError):
            await db_session.flush()


# ---------------------------------------------------------------------------
# State enum storage: lowercase values in the DB, nullable from_state
# ---------------------------------------------------------------------------

class TestStateEnumStorage:

    async def test_state_enum_stored_as_lowercase_value(self, db_session):
        inc = Incident(detection_mode=DetectionMode.FULL)
        db_session.add(inc)
        await db_session.flush()

        event = TimelineEvent(
            incident_id=inc.id,
            from_state=None,                    # creation event
            to_state=IncidentState.DETECTING,
            agent_type="orchestrator",
            agent_instance_id="orchestrator-1",
        )
        db_session.add(event)
        await db_session.flush()

        # Raw SQL bypasses the ORM's enum conversion
        status = (await db_session.execute(
            text("SELECT status FROM incidents WHERE id = :id"),
            {"id": inc.id},
        )).scalar_one()
        row = (await db_session.execute(
            text("SELECT from_state, to_state FROM timeline_events WHERE id = :id"),
            {"id": event.id},
        )).one()

        assert status == "detecting"      # value, not name ("DETECTING")
        assert row.from_state is None
        assert row.to_state == "detecting"

    async def test_invalid_state_string_rejected_on_write(self, db_session):
        db_session.add(
            Incident(detection_mode=DetectionMode.FULL, status="not_a_state")
        )
        with pytest.raises(StatementError, match="not_a_state"):
            await db_session.flush()

# ---------------------------------------------------------------------------
# Foreign keys: child tables -> incidents.id
# ---------------------------------------------------------------------------

_REQUIRED_FIELDS = {
    TimelineEvent: dict(
        from_state=IncidentState.DETECTING,
        to_state=IncidentState.DIAGNOSING,
        agent_type="orchestrator",
        agent_instance_id="orchestrator-1",
    ),
    AuditLog: dict(
        decision_type="safety_review",
        agent_type="safety",
        agent_instance_id="safety-1",
        detection_mode=DetectionMode.FULL,
    ),
    RemediationState: dict(
        runbook_id="restart-pod",
    ),
}

CHILD_MODELS = list(_REQUIRED_FIELDS)


def _make_child(model_cls, incident_id):
    return model_cls(incident_id=incident_id, **_REQUIRED_FIELDS[model_cls])

class TestForeignKeys:

    @pytest.mark.parametrize("model_cls", CHILD_MODELS)
    async def test_child_rejects_missing_parent(self, db_session, model_cls):
        db_session.add(_make_child(model_cls, incident_id=uuid.uuid4()))

        with pytest.raises(IntegrityError):
            await db_session.flush()

    @pytest.mark.parametrize("model_cls", CHILD_MODELS)
    async def test_child_accepts_existing_parent(self, db_session, incident, model_cls):
        
        child = _make_child(model_cls, incident_id=incident.id)
        db_session.add(child)
        await db_session.flush()
        
        assert child.incident_id == incident.id
        assert child.id is not None

    @pytest.mark.parametrize("model_cls", CHILD_MODELS)
    async def test_parent_with_children_cannot_be_deleted(self, db_session, incident, model_cls):
        
        child = _make_child(model_cls, incident_id=incident.id)
        db_session.add(child)
        await db_session.flush()

        await db_session.delete(incident)
        with pytest.raises(IntegrityError):
            await db_session.flush()

# ---------------------------------------------------------------------------
# RateLimitRecord: the UniqueConstraint works as an ON CONFLICT target
# ---------------------------------------------------------------------------

class TestRateLimitRecordUpsert:

    async def test_on_conflict_upsert_increments(self, db_session):
        # Raw SQL bypasses the model's Python-side defaults, so `timestamp`
        # (NOT NULL, no server default) must be supplied explicitly.
        upsert = text("""
            INSERT INTO rate_limit_records (action_fingerprint, namespace, count, timestamp)
            VALUES (:fp, :ns, 1, now())
            ON CONFLICT (action_fingerprint, namespace)
            DO UPDATE SET count = rate_limit_records.count + 1, timestamp = now()
        """)
        params = {"fp": "test_fp", "ns": "test_ns"}

        await db_session.execute(upsert, params)
        await db_session.execute(upsert, params)

        result = await db_session.execute(
            text("""
                SELECT count(*) AS rows, max(count) AS count
                FROM rate_limit_records
                WHERE action_fingerprint = :fp AND namespace = :ns
            """),
            params,
        )
        row = result.one()

        assert row.rows == 1      # the second insert updated in place
        assert row.count == 2
