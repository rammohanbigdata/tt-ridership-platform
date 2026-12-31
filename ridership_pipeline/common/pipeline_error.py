"""The one error type the pipeline raises for problems it recognises.

Every PipelineError names what failed (the step, table or file) and what to do about it,
so the message in the Databricks job output or the local console is enough to start
triage. The original Spark or file-system error is kept as the cause (raise ... from error).
A PipelineError is a RuntimeError, so the job run is always marked as failed.
"""
from typing import Optional


class PipelineError(RuntimeError):
    """A recognised pipeline failure, with the step it happened in and a suggested action."""

    def __init__(self, message: str, step_name: Optional[str] = None, suggested_action: Optional[str] = None):
        """Build the error message from what failed, where it failed and what to do next.

        Args:
            message: what went wrong, naming the table, file or check involved.
            step_name: the pipeline step that failed, when known.
            suggested_action: the next thing the on-call engineer should do.
        """
        self.step_name = step_name
        self.suggested_action = suggested_action
        full_message = f"[step {step_name}] {message}" if step_name else message
        if suggested_action:
            full_message += f" | Action: {suggested_action}"
        super().__init__(full_message)
