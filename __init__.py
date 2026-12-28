"""Wrap native Feishu output and observe numeric usage and explicitly public summaries."""
from .adapter import CardFeishuAdapter
from .feishu_bridge import platform_options


def _legacy_options():
    """Pre-0.23.6 layout: core's bundled adapter module owns ``register(ctx)``."""
    from plugins.platforms.feishu.adapter import register as bundled_register

    class Capture:
        def register_platform(self, **options):
            self.options = options

    capture = Capture()
    bundled_register(capture)
    return capture.options


def register(ctx):
    if ctx.profile_name != 'default':
        return
    options = platform_options(_legacy_options)
    options['adapter_factory'] = CardFeishuAdapter
    ctx.register_platform(**options)
    from .turn_usage import record_response
    ctx.register_hook('post_api_request', record_response)
