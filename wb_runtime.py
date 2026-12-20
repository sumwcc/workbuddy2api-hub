#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Zero-dependency runtime constants and live gateway singleton resolver.

Provides the single authoritative source for shared constants (such as
``CHAT_PATH``) and safely resolves the live ``wb_proxy`` module when the
process is started directly as ``python3 wb_proxy.py`` (where the running
instance lives under ``sys.modules['__main__']`` instead of ``'wb_proxy'``).
"""

import sys

CHAT_PATH = "/v2/chat/completions"

_DEFAULT_REQUIRED_ATTRS = ("add_log_entry", "LOG_BUFFER")


def resolve_proxy_module(required_attrs=None, fallback_import=True):
    """Return the active ``wb_proxy`` module instance without double-loading it.

    Checks ``__main__`` first (PM2 / Docker launches ``python3 wb_proxy.py``),
    then ``sys.modules['wb_proxy']``, and only imports ``wb_proxy`` lazily when
    neither is present and ``fallback_import`` is True.
    """
    attrs = tuple(required_attrs) if required_attrs else _DEFAULT_REQUIRED_ATTRS
    main = sys.modules.get("__main__")
    if main is not None and all(hasattr(main, attr) for attr in attrs):
        return main
    cached = sys.modules.get("wb_proxy")
    if cached is not None and all(hasattr(cached, attr) for attr in attrs):
        return cached
    if not fallback_import:
        return None
    import wb_proxy as module
    return module
