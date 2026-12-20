#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Unified registry for extension provider realms (CodeArts, Lingxi, Mistral).

Centralizes lazy module resolution, config read/write, and readiness checks so
``wb_settings`` and ``wb_proxy`` do not hardcode duplicate per-provider import
branches. Note: health/keepalive passthrough helpers accept ``**kwargs`` to
support future ``wb_proxy`` ``/health`` and ``wb_scheduler`` wiring (Stage 3)
without forcing a risky rewrite right now. Must remain stdlib-only and never
import ``wb_settings`` or ``wb_proxy`` at module top level.
"""

from dataclasses import dataclass
import importlib
import logging


logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ProviderSpec:
    realm: str
    module_name: str
    label: str


PROVIDER_ORDER = ("codearts", "lingxi", "mistral")

PROVIDERS = {
    "codearts": ProviderSpec(realm="codearts", module_name="wb_codearts", label="CodeArts"),
    "lingxi": ProviderSpec(realm="lingxi", module_name="wb_lingxi", label="Lingxi"),
    "mistral": ProviderSpec(realm="mistral", module_name="wb_mistral", label="Mistral"),
}


def get_spec(realm):
    return PROVIDERS.get(str(realm or "").strip().lower())


def get_provider_module(realm):
    """Lazily import and return the provider module for ``realm``."""
    spec = get_spec(realm)
    if spec is None:
        raise KeyError("Unknown provider realm: %r" % (realm,))
    return importlib.import_module(spec.module_name)


def list_provider_realms():
    return list(PROVIDER_ORDER)


def load_provider_config(realm, accounts_dir):
    return get_provider_module(realm).load_config(accounts_dir)


def save_provider_config(realm, accounts_dir, patch):
    return get_provider_module(realm).save_config(accounts_dir, patch)


def provider_configured(realm, accounts_dir):
    return bool(get_provider_module(realm).configured(accounts_dir))


def configured_provider_realms(accounts_dir):
    """Return configured extension realms, isolating per-provider failures."""
    out = []
    for realm in PROVIDER_ORDER:
        try:
            if provider_configured(realm, accounts_dir):
                out.append(realm)
        except Exception as exc:
            logger.warning("provider_configured failed for %s: %s", realm, exc)
    return out


def provider_health(realm, cfg, **kwargs):
    return get_provider_module(realm).health(cfg, **kwargs)


def keepalive_provider(realm, cfg, **kwargs):
    return get_provider_module(realm).keepalive(cfg, **kwargs)
