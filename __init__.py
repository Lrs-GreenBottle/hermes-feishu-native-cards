"""Wrap native Feishu output; never subscribe to model/tool content events."""
from .adapter import CardFeishuAdapter


def register(ctx):
    if ctx.profile_name != 'default':
        return
    from plugins.platforms.feishu.adapter import register as bundled_register

    class Capture:
        def register_platform(self, **options):
            self.options = options

    capture = Capture()
    bundled_register(capture)
    options = dict(capture.options)
    options['adapter_factory'] = CardFeishuAdapter
    ctx.register_platform(**options)
