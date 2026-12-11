"""Render the executor's failure verdict as one scoped Feishu process row."""
import asyncio
from .native_transport import Purpose, turn


def report(controller, tool_name, kwargs):
    state, ctx = turn.get(), controller._ctx
    if (kwargs.get('is_error') is True and state is not None
            and state.adapter is getattr(ctx, '_status_adapter', None)
            and ctx.tool_progress_enabled and ctx._run_still_current()):
        record(state, tool_name, kwargs.get('result'))


def record(state, tool_name, result, *, label=''):
    if not tool_name or tool_name == 'clarify' or state.phase != 'running' or state.loop is None or state.loop.is_closed():
        return
    from agent.display import _detect_tool_failure
    _, detail = _detect_tool_failure(tool_name, result)

    async def publish():
        with state.adapter._media_delivery_scope(state.event.source):
            await state.put(f'{label}{tool_name} 执行出错{detail}', Purpose('process', id(state)), error=True)

    future = asyncio.run_coroutine_threadsafe(publish(), state.loop)
    state.tool_error_updates.add(future)
    future.add_done_callback(state.tool_error_updates.discard)


async def drain(state):
    if state.tool_error_updates:
        await asyncio.gather(*(asyncio.wrap_future(future) for future in tuple(state.tool_error_updates)),
                             return_exceptions=True)
