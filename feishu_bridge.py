"""Locate the Feishu platform adapter across Hermes' platform split.

Up to v0.23.5 the adapter shipped inside core (``plugins.platforms.feishu``). From v0.23.6 it ships
as the official catalog plugin, which the loader imports as ``hermes_plugins.feishu``. Both layouts
expose the same ``adapter`` module (``FeishuAdapter``, ``_load_lark_oapi``, the lark request
helpers), so resolve it once here and let the rest of this plugin stay layout-agnostic.
"""
from __future__ import annotations

import importlib
import importlib.util
import sys
import types

from hermes_constants import get_hermes_home


def feishu_package():
    plugin_dir = get_hermes_home() / 'plugins' / 'feishu'
    init_file = (plugin_dir / '__init__.py').resolve()
    if not init_file.is_file():
        return importlib.import_module('plugins.platforms.feishu')
    for name, module in sys.modules.copy().items():
        if name != 'hermes_plugins.feishu' and not name.startswith('hermes_plugins.feishu__home_'):
            continue
        if getattr(module, '__file__', None) == str(init_file):
            return module

    # Standalone regression tests load the card plugin outside Hermes' plugin loader.
    name = __package__ + '._standalone_feishu'
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(
        name, init_file, submodule_search_locations=[str(init_file.parent)])
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
    except BaseException:
        sys.modules.pop(name, None)
        raise
    return module


def feishu_adapter():
    """The adapter module of whichever layout is installed."""
    package = feishu_package()
    cached = getattr(package, 'adapter', None)
    if isinstance(cached, types.ModuleType):
        return cached
    return importlib.import_module(package.__name__ + '.adapter')


def platform_options(capture_legacy):
    """``PlatformEntry`` kwargs for Feishu; *capture_legacy* supplies them on the pre-0.23.6 layout,
    whose adapter module carries ``register`` instead of the plugin's ``register.platform_kwargs``."""
    package = feishu_package()
    try:
        registration = importlib.import_module(package.__name__ + '.register')
    except Exception:
        registration = None
    if registration is not None and hasattr(registration, 'platform_kwargs'):
        return dict(registration.platform_kwargs())
    return dict(capture_legacy())
