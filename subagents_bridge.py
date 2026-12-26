"""Delegate-task internals this plugin wraps.

v0.23.6 moved the delegation tool out of ``tools`` into ``agent.subagents`` (``batch``, ``spawn``,
``progress``, ``redaction``). Both layouts expose the same functions, so bind them once here.
"""
from __future__ import annotations

try:  # v0.23.6+
    from agent.subagents import batch, progress, redaction, spawn
except ImportError:  # pre-0.23.6: the tool lived in ``tools``
    from tools import delegate_tool as spawn
    from tools import delegate_tool_dispatch as batch
    from tools import delegate_tool_progress as progress
    from tools import delegation_redaction as redaction

child_task_message = progress.child_task_message
redact_child_result = redaction.redact_child_result
redact_child_text = redaction.redact_child_text

__all__ = ['batch', 'spawn', 'progress', 'redaction', 'child_task_message',
           'redact_child_result', 'redact_child_text']
