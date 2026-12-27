"""
Canonical NATS JetStream subjects.

Naming conventions:
    sre.<domain>.<event>

Examples:
    sre.incidents.detected
    sre.diagnosis.complete
    sre.approval.requested
"""


# =========================================================== #
# INCIDENTS stream                                            #
# =========================================================== #
INCIDENT_DETECTED       = "sre.incidents.detected"
INCIDENT_RESOLVED       = "sre.incidents.resolved"
INCIDENT_ESCALATED      = "sre.incidents.escalated"
INCIDENT_STATE_CHANGED  = "sre.incidents.state_changed"
# state_changed: for state-centric consumers only (SLA tracking, audit
# analytics). Dashboard subscribes to OPS domain events directly, not this.


# =========================================================== #
#OPS stream                                                   #
# =========================================================== #

# Commands — Orchestrator dispatches the next agent per FSM transition
DIAGNOSIS_REQUESTED      = "sre.diagnosis.requested"
REMEDIATION_REQUESTED    = "sre.remediation.requested"
# payload on retry: excluded_runbook_ids, prior_attempt_failure
# {reason, failed_check, guidance}


SAFETY_REVIEW_REQUESTED  = "sre.safety.review_requested"
EXECUTION_REQUESTED      = "sre.execution.requested"
VALIDATION_REQUESTED     = "sre.validation.requested"

# Results — agent reports back to Orchestrator
DIAGNOSIS_COMPLETE       = "sre.diagnosis.complete"
REMEDIATION_READY        = "sre.remediation.ready"
PREFLIGHT_PASSED         = "sre.preflight.passed"
PREFLIGHT_FAILED         = "sre.preflight.failed"
SAFETY_REVIEW_PASSED     = "sre.safety.review_passed"
SAFETY_REVIEW_FAILED     = "sre.safety.review_failed"
SAFETY_APPROVAL_REQUIRED = "sre.safety.approval_required" 
EXECUTION_COMPLETE       = "sre.execution.complete"
EXECUTION_FAILED         = "sre.execution.failed"
VALIDATION_PASSED        = "sre.validation.passed"
VALIDATION_FAILED        = "sre.validation.failed"

# Human Approval: Orchestrator <-> dashboard/human.
APPROVAL_REQUESTED  = "sre.approval.requested"
APPROVAL_RECEIVED   = "sre.approval.received"


# =========================================================== #
#LEARNING stream                                              #
# =========================================================== #
LEARNING_QUERY      = "sre.learning.query"
LEARNING_RECORDED   = "sre.learning.recorded"

# =========================================================== #
#AGENTS stream                                                #
# =========================================================== #
AGENT_HEARTBEAT     = "sre.agent.heartbeat"

# ---------------------------------------------------------------------------
# DEFERRED - ranked Candidates deferred; v1 retries by "excluded_runbook_ids" —---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# Future streams — uncomment when a second consumer needs raw data
# ---------------------------------------------------------------------------
# OBSERVABILITY_METRIC    = "sre.observability.metric"
# OBSERVABILITY_LOG       = "sre.observability.log"
# OBSERVABILITY_ALERT     = "sre.observability.alert"
# OBSERVABILITY_TRACE     = "sre.observability.trace"
# PREDICTION_WARNING      = "sre.prediction.warning"
# NOTIFICATION_REQUESTED  = "sre.notification.requested"
# CLUSTER_REGISTERED      = "sre.clusters.registered"
# POLICY_UPDATED          = "sre.policy.updated"
# FEEDBACK_RUNBOOK        = "sre.feedback.runbook.submitted"