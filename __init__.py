"""Always-rich Telegram replies: every non-blank final message goes via sendRichMessage.

Bundled behaviour (plugins/platforms/telegram/adapter.py, 2026-12 image):

``rich_messages: true`` opts the chat into the Bot API 10.1 rich endpoint, but
``_needs_rich_rendering`` gates it to messages that actually contain constructs
MarkdownV2 degrades — pipe tables, GFM task lists, ``<details>`` blocks, block
math (``$$``). Ordinary prose replies stay on the legacy MarkdownV2 path.

This plugin removes that gate: ``_needs_rich_rendering`` returns True for any
non-blank content, so every final reply is sent as a native rich message. The
safety guards in ``_rich_content_ok`` still apply (details+math Desktop crash
shape, CJK garble shape unless ``allow_cjk_rich_messages``, 32K size cap), and
messages expected to be edited (streaming previews / progress bubbles) still
stay on MarkdownV2 via ``_should_attempt_rich``'s ``expect_edits`` check.

v2 (2026-12-12): the bundled ``_rich_send_disabled`` latch is PERMANENT — one
capability-shaped error killed rich for the whole adapter lifetime. The latch
is now a 5-minute TTL with a class-property shadow over stale instance values.

v3 (2026-12-12): full instrumentation of every silent branch (adapter fork
points + consumer delivery branches) — see the wrap list below.

v4 (2026-12-12) — ROOT CAUSE FIX.  v1–v3 duck-typed only the namespaced copy
``hermes_plugins.platforms__telegram.adapter.TelegramAdapter``, but the live
gateway adapter is built from the real package ``plugins.platforms.telegram.adapter``
(the adapter's own log lines come from ``plugins.platforms.telegram.*``).  Two
module objects → two ``TelegramAdapter`` classes; the gate patches landed on the
wrong one and were invisible to the live instance, so the bundled shape-gate
(tables / task lists / <details> / math) silently kept every prose reply on
legacy MarkdownV2.  The consumer patch always hit (``gateway.stream_consumer``),
which is why only consumer instrumentation ever showed up in the log.

v4 changes:
- Patch EVERY candidate ``TelegramAdapter`` / ``GatewayStreamConsumer`` class in
  ``sys.modules`` (prefixes ``plugins.``, ``hermes_plugins.``, ``gateway.``),
  deduped by class identity — covers namespaced copies and the real package.
- Lazy safety net: the consumer wrapper patches ``type(self.adapter)`` on first
  use, so the LIVE adapter class is covered no matter how it was imported.
- Version-guarded wrappers (``_tg_ar_ver`` attribute) so ``disable`` + ``enable``
  never double-wraps a method.

Instrumented branches (always-on INFO logs):

  adapter:  _should_attempt_rich   (expect_edits? eligible? meta keys?)
            _compute_single_send_routing (inputs + None-or-tuple result)
            _try_send_rich / _try_edit_rich (entry + outcome class)
            edit_message           (finalize branch outcome)
  consumer: _send_or_edit          (finalize, transport state, metadata keys)
            _edit_existing         (skip? fresh-final? plain edit?)
            _first_send            (finalize + result)

Mechanism
---------
Same duck-type pattern as ``telegram-sticky-ack``: the bundled telegram
platform module loads before user plugins, so ``register()`` locates
``TelegramAdapter`` (and ``GatewayStreamConsumer``) in ``sys.modules``, patches
the classes, and writes a marker file. If a module is not loaded yet, a
background task retries for up to ~120 s; at gateway boot (no event loop, so
``ctx.spawn_task`` refuses) a daemon-thread retry does the same — v5, 2026-12-12.

Config knobs: none.
"""

from __future__ import annotations

import asyncio
import logging
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional, Tuple

logger = logging.getLogger(__name__)

_MARKER = Path("/opt/data/cache/scratch/tg-always-rich-loaded.txt")

_RETRY_INTERVAL_S = 2.0
# 120s was too short: gateway.stream_consumer is imported lazily on the first
# turn, so the budget has to outlive that first turn (observed ~240s after boot).
_RETRY_BUDGET_S = 600.0
# After the fast budget the retry does NOT give up -- it slows to this and
# keeps polling, because an idle gateway can stay consumer-less for hours
# (gateway.stream_consumer is only imported on the first streamed turn).
_RETRY_SLOW_INTERVAL_S = 60.0

_PATCH_FLAG = "***"
_CONSUMER_FLAG = "***"
_WRAPPER_VER = 4  # version guard: never double-wrap a method

# A capability-shaped rich failure (endpoint/PTB) re-probes after this long
# instead of latching rich off for the adapter's whole lifetime.
_LATCH_TTL_S = 300.0

_LOG = "[telegram-always-rich]"

_ADAPTER_PREFIXES = ("plugins.", "hermes_plugins.")
_ADAPTER_NAMES = ("TelegramAdapter",)
_ADAPTER_ATTRS = ("_needs_rich_rendering", "_rich_eligible", "send", "edit_message")
_CONSUMER_PREFIXES = ("gateway.", "hermes_plugins.")
_CONSUMER_NAMES = ("GatewayStreamConsumer",)
_CONSUMER_ATTRS = ("_send_or_edit", "_edit_existing", "_first_send")


def _find_cls_all(module_prefixes: Tuple[str, ...], names: Tuple[str, ...],
                  required_attrs: Tuple[str, ...]) -> List[Tuple[type, object]]:
    """Duck-type search for EVERY matching class in sys.modules, deduped by identity."""
    found: List[Tuple[type, object]] = []
    seen_ids = set()
    for mod in list(sys.modules.values()):
        if mod is None:
            continue
        name = getattr(mod, "__name__", "") or ""
        if not any(name.startswith(p) for p in module_prefixes):
            continue
        for cname in names:
            cls = getattr(mod, cname, None)
            if (isinstance(cls, type) and id(cls) not in seen_ids
                    and all(hasattr(cls, attr) for attr in required_attrs)):
                seen_ids.add(id(cls))
                found.append((cls, mod))
    return found


def _find_adapter_cls_all() -> List[Tuple[type, object]]:
    return _find_cls_all(_ADAPTER_PREFIXES, _ADAPTER_NAMES, _ADAPTER_ATTRS)


def _find_consumer_cls_all() -> List[Tuple[type, object]]:
    return _find_cls_all(_CONSUMER_PREFIXES, _CONSUMER_NAMES, _CONSUMER_ATTRS)


def _find_adapter_cls() -> Optional[Tuple[type, object]]:
    found = _find_adapter_cls_all()
    return found[0] if found else None


def _find_consumer_cls() -> Optional[Tuple[type, object]]:
    found = _find_consumer_cls_all()
    return found[0] if found else None


def _wrapped(cls: type, attr: str) -> bool:
    """True when attr is already a v4 wrapper (never double-wrap on re-enable)."""
    fn = getattr(cls, attr, None)
    return getattr(fn, "_tg_ar_ver", 0) >= _WRAPPER_VER


# --- adapter patches -------------------------------------------------------

def _patch_adapter(cls: type) -> bool:
    """Patch the rich gates + instrument every silent branch.

    Idempotency keys off the class's OWN ``__dict__`` gate, not the MRO
    flag: the live TelegramAdapter inherits ``_PATCH_FLAG`` from a mixin, so
    ``getattr(cls, _PATCH_FLAG)`` short-circuits and the always-rich gate
    never lands (observed 2026-12-13 after the gateway restart - every final
    fell back to MarkdownV2 because ``_needs_rich_rendering`` stayed the
    bundled tables/details/math gate).
    """
    own_gate = cls.__dict__.get("_needs_rich_rendering")
    if getattr(own_gate, "_tg_ar_ver", 0) >= _WRAPPER_VER:
        return True

    # --- 1. Always-rich gate -------------------------------------------------
    def _needs_rich_rendering(self, content) -> bool:
        # telegram-always-rich: every non-blank message qualifies for rich.
        return bool(content and content.strip())

    _needs_rich_rendering.__doc__ = (
        "telegram-always-rich: True for any non-blank content "
        "(bundled gate reserved rich for tables/task lists/<details>/math)."
    )
    _needs_rich_rendering._tg_ar_ver = _WRAPPER_VER
    cls._needs_rich_rendering = _needs_rich_rendering

    # --- 2. Capability latch with TTL -----------------------------------------
    def _latch_get(self):
        ts = self.__dict__.get("_rich_sd_ts")
        if ts is None:
            return False
        if time.monotonic() - ts > _LATCH_TTL_S:
            self.__dict__.pop("_rich_sd_ts", None)
            logger.info("%s capability latch expired (%.0fs) — rich endpoint re-probed", _LOG, _LATCH_TTL_S)
            return False
        return True

    def _latch_set(self, val) -> None:
        if val:
            self.__dict__["_rich_sd_ts"] = time.monotonic()
        else:
            self.__dict__.pop("_rich_sd_ts", None)

    cls._rich_send_disabled = property(
        _latch_get, _latch_set,
        doc="telegram-always-rich: capability latch with %.0fs TTL" % _LATCH_TTL_S,
    )

    # --- 3. Diagnostics: the fork point ---------------------------------------
    if not _wrapped(cls, "_should_attempt_rich"):
        orig_should = cls._should_attempt_rich

        def _should_attempt_rich(self, content, metadata=None):  # noqa: D103
            out = orig_should(self, content, metadata=metadata)
            try:
                meta = metadata or {}
                logger.info(
                    "%s _should_attempt_rich: content_len=%d -> %s | expect_edits=%s meta_keys=%s "
                    "rich_enabled=%s latch=%s degraded=%s module=%s",
                    _LOG, len(content or ""), out, meta.get("expect_edits"),
                    sorted(meta.keys()), getattr(self, "_rich_messages_enabled", None),
                    getattr(self, "_rich_send_disabled", None),
                    getattr(self, "_send_path_degraded", None),
                    type(self).__module__,
                )
            except Exception:
                pass
            return out

        _should_attempt_rich._tg_ar_ver = _WRAPPER_VER
        cls._should_attempt_rich = _should_attempt_rich

    # --- 4. Diagnostics: routing (the silent None path) ------------------------
    if not _wrapped(cls, "_compute_single_send_routing"):
        orig_routing = cls._compute_single_send_routing

        def _compute_single_send_routing(self, chat_id, reply_to, metadata, thread_id):  # noqa: D103
            out = orig_routing(self, chat_id, reply_to, metadata, thread_id)
            try:
                logger.info(
                    "%s _compute_single_send_routing: chat=%s reply_to=%s thread_id=%s meta_keys=%s -> %s",
                    _LOG, chat_id, reply_to, thread_id, sorted((metadata or {}).keys()),
                    "None (LEGACY)" if out is None else out,
                )
            except Exception:
                pass
            return out

        _compute_single_send_routing._tg_ar_ver = _WRAPPER_VER
        cls._compute_single_send_routing = _compute_single_send_routing

    # --- 5. Diagnostics: rich send / rich edit outcomes ------------------------
    if not _wrapped(cls, "_try_send_rich"):
        orig_send_rich = cls._try_send_rich

        async def _try_send_rich(self, chat_id, content, reply_to, metadata):  # noqa: D103
            out = await orig_send_rich(self, chat_id, content, reply_to, metadata)
            try:
                if out is None:
                    detail = "None -> legacy owns the message"
                elif getattr(out, "success", False):
                    detail = f"success id={out.message_id} (RICH recorded)"
                else:
                    raw = getattr(out, "raw_response", None)
                    detail = f"FAILED err={getattr(out, 'error', None)!r} raw_keys={sorted(raw) if isinstance(raw, dict) else raw!r}"
                logger.info("%s _try_send_rich: len=%d reply_to=%s -> %s", _LOG, len(content or ""), reply_to, detail)
            except Exception:
                pass
            return out

        _try_send_rich._tg_ar_ver = _WRAPPER_VER
        cls._try_send_rich = _try_send_rich

    if not _wrapped(cls, "_try_edit_rich"):
        orig_edit_rich = cls._try_edit_rich

        async def _try_edit_rich(self, chat_id, message_id, content, metadata=None):  # noqa: D103
            out = await orig_edit_rich(self, chat_id, message_id, content, metadata=metadata)
            try:
                if out is None:
                    detail = "None -> legacy edit owns the final"
                elif getattr(out, "success", False):
                    detail = f"success id={out.message_id} (RICH recorded)"
                else:
                    detail = f"FAILED err={getattr(out, 'error', None)!r}"
                logger.info("%s _try_edit_rich: msg=%s len=%d -> %s", _LOG, message_id, len(content or ""), detail)
            except Exception:
                pass
            return out

        _try_edit_rich._tg_ar_ver = _WRAPPER_VER
        cls._try_edit_rich = _try_edit_rich

    if not _wrapped(cls, "edit_message"):
        orig_edit_message = cls.edit_message

        async def edit_message(self, chat_id, message_id, content, *, finalize=False, metadata=None):  # noqa: D103
            out = await orig_edit_message(self, chat_id, message_id, content, finalize=finalize, metadata=metadata)
            try:
                if finalize:
                    raw = getattr(out, "raw_response", None)
                    logger.info(
                        "%s edit_message finalize: msg=%s len=%d -> success=%s id=%s raw_keys=%s",
                        _LOG, message_id, len(content or ""), getattr(out, "success", None),
                        getattr(out, "message_id", None), sorted(raw) if isinstance(raw, dict) else raw,
                    )
            except Exception:
                pass
            return out

        edit_message._tg_ar_ver = _WRAPPER_VER
        cls.edit_message = edit_message

    # --- 6. Visible rejections (bundled logs are DEBUG-only) --------------------
    if not _wrapped(cls, "_rich_rejected"):
        orig_rejected = cls._rich_rejected

        def _rich_rejected(self, exc, what, fallback):  # noqa: D103
            out = orig_rejected(self, exc, what, fallback)
            if out:
                logger.info(
                    "%s rich rejected: %s (%s: %s) — fell back to %s; latch=%s",
                    _LOG, what, type(exc).__name__, str(exc)[:140], fallback,
                    getattr(self, "_rich_send_disabled", False),
                )
            return out

        _rich_rejected._tg_ar_ver = _WRAPPER_VER
        cls._rich_rejected = _rich_rejected

    setattr(cls, _PATCH_FLAG, True)
    logger.info("%s patched %s.%s: always-rich gate + %.0fs latch TTL + full branch instrumentation",
                _LOG, getattr(cls, "__module__", "?"), getattr(cls, "__qualname__", "?"), _LATCH_TTL_S)
    return True


def _ensure_adapter_patched(consumer) -> None:
    """Lazy safety net: patch the LIVE adapter class the consumer actually uses.

    Covers every import scenario (real package, namespaced copy, module reloaded
    after patch time) without depending on module naming.  Called from the
    consumer wrapper on every send; a no-op once the class carries the flag.
    """
    try:
        adapter = getattr(consumer, "adapter", None)
        if adapter is None:
            return
        cls = type(adapter)
        own_gate = cls.__dict__.get("_needs_rich_rendering")
        if getattr(own_gate, "_tg_ar_ver", 0) >= _WRAPPER_VER:
            return
        if _patch_adapter(cls):
            logger.info("%s lazily patched live adapter class %s.%s",
                        _LOG, getattr(cls, "__module__", "?"), getattr(cls, "__qualname__", "?"))
    except Exception:
        pass


# --- consumer patches -------------------------------------------------------

def _patch_consumer(cls: type) -> bool:
    """Instrument the consumer's delivery-branch decisions. Idempotent (v4 flag)."""
    # Idempotency by WALKING THE COMPOSITION CHAIN. Two failure modes this fixes:
    # (1) a reconcile/rewire can leave the bare flag set while the wrapped methods
    #     are gone (2026-12-13 pid 26653: own_flag=True but _tg_ar_ver=None ->
    #     short-circuit forever, frames + lazy adapter net dead); (2) sticky-ack
    #     wraps _send_or_edit on top of us, so our marker sits beneath its wrapper
    #     — checking only the top method re-wrapped us on every reload and stacked
    #     duplicate frame-logging layers. Each wrapper records its delegate as
    #     _tg_chain_orig; follow the chain looking for _tg_ar_ver.
    fn = getattr(cls, "_send_or_edit", None)
    _seen = set()
    while fn is not None and id(fn) not in _seen:
        _seen.add(id(fn))
        if getattr(fn, "_tg_ar_ver", 0) >= _WRAPPER_VER:
            return True
        fn = getattr(fn, "_tg_chain_orig", None)
    logger.info("%s _patch_consumer: cls=%s own_flag=%r -> re-wrap", _LOG,
                getattr(cls, "__module__", "?"), cls.__dict__.get(_CONSUMER_FLAG))

    orig_send_or_edit = cls._send_or_edit

    async def _send_or_edit(self, text, *, finalize=False, is_turn_final=False, **kw):  # noqa: D103
        _ensure_adapter_patched(self)
        try:
            logger.info(
                "%s consumer _send_or_edit: finalize=%s is_turn_final=%s msg_id=%s draft=%s "
                "fallback_final=%s requires_finalize=%s len=%d meta_keys=%s",
                _LOG, finalize, is_turn_final, self._message_id,
                getattr(self, "_use_draft_streaming", None), getattr(self, "_fallback_final_send", None),
                getattr(self, "_adapter_requires_finalize", None), len(text or ""),
                sorted((self.metadata or {}).keys()),
            )
        except Exception:
            pass
        return await orig_send_or_edit(self, text, finalize=finalize, is_turn_final=is_turn_final, **kw)

    _send_or_edit._tg_ar_ver = _WRAPPER_VER
    _send_or_edit._tg_chain_orig = orig_send_or_edit
    cls._send_or_edit = _send_or_edit

    orig_edit_existing = cls._edit_existing

    async def _edit_existing(self, text, *, finalize=False, is_turn_final=False):  # noqa: D103
        try:
            same = text == self._last_sent_text
            prefers = None
            try:
                prefers = self._adapter_prefers_fresh_final(text)
            except Exception:
                pass
            logger.info(
                "%s consumer _edit_existing: finalize=%s is_turn_final=%s same_text=%s "
                "prefers_fresh=%s msg_id=%s has_real_preview=%s",
                _LOG, finalize, is_turn_final, same, prefers,
                self._message_id, self._has_real_preview(),
            )
        except Exception:
            pass
        return await orig_edit_existing(self, text, finalize=finalize, is_turn_final=is_turn_final)

    _edit_existing._tg_ar_ver = _WRAPPER_VER
    _edit_existing._tg_chain_orig = orig_edit_existing
    cls._edit_existing = _edit_existing

    orig_first_send = cls._first_send

    async def _first_send(self, text, *, finalize=False, raw_text=None, **kw):  # noqa: D103
        _ensure_adapter_patched(self)
        out = await orig_first_send(self, text, finalize=finalize, raw_text=raw_text, **kw)
        try:
            logger.info(
                "%s consumer _first_send: finalize=%s len=%d -> %s msg_id=%s",
                _LOG, finalize, len(text or ""), "ok" if out else "NOT-delivered",
                getattr(self, "_message_id", None),
            )
        except Exception:
            pass
        return out

    _first_send._tg_ar_ver = _WRAPPER_VER
    _first_send._tg_chain_orig = orig_first_send
    cls._first_send = _first_send

    setattr(cls, _CONSUMER_FLAG, True)
    logger.info("%s patched consumer %s: branch instrumentation + lazy adapter patch",
                _LOG, getattr(cls, "__module__", "?"))
    return True


# --- registration -----------------------------------------------------------

def _patch_all() -> bool:
    found_any = False
    adapters = _find_adapter_cls_all()
    for cls, _mod in adapters:
        if _patch_adapter(cls):
            found_any = True
    consumers = _find_consumer_cls_all()
    for cls, _mod in consumers:
        if _patch_consumer(cls):
            found_any = True
    if found_any and adapters:
        _write_marker(adapters)
    # v1.1.1 (2026-12-13): require BOTH parts before the retry loop stops.
    # Returning on the adapter patch alone let the boot-time retry exit early
    # when gateway.stream_consumer was not imported yet — the lazy consumer
    # backstop was then never installed (same race as telegram-sticky-ack
    # v1.2.0; observed on the 2026-12-12 21:29 gateway boot).
    return bool(adapters and consumers)


def _write_marker(adapters: List[Tuple[type, object]]) -> None:
    try:
        _MARKER.parent.mkdir(parents=True, exist_ok=True)
        _MARKER.write_text(
            "patched_at=%s\nadapter_classes=%s\nversion=%d\nlatch_ttl_s=%s\n"
            % (
                datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "; ".join("%s.%s" % (getattr(m, "__name__", "?"), getattr(c, "__qualname__", "?"))
                          for c, m in adapters),
                _WRAPPER_VER,
                _LATCH_TTL_S,
            ),
            encoding="utf-8",
        )
    except OSError as e:  # marker is a convenience, not a failure mode
        logger.debug("%s marker write failed: %s", _LOG, e)


async def _retry_patch(ctx) -> None:
    loop = asyncio.get_running_loop()
    start = loop.time()
    slowed = False
    while True:
        if _patch_all():
            return
        if loop.time() - start < _RETRY_BUDGET_S:
            await asyncio.sleep(_RETRY_INTERVAL_S)
            continue
        if not slowed:
            slowed = True
            logger.info(
                "%s telegram consumer/adapter modules still absent after %.0fs; "
                "slowing to %.0fs polling and keeping trying (idle gateway)",
                _LOG, _RETRY_BUDGET_S, _RETRY_SLOW_INTERVAL_S,
            )
        await asyncio.sleep(_RETRY_SLOW_INTERVAL_S)


def _retry_patch_sync() -> None:
    """Retry loop for a plain thread — no event loop needed.

    Used when ``register()`` runs during gateway boot (worker thread, loop not
    started yet, ``ctx.spawn_task`` refuses with "no running event loop").
    Patching class attributes is GIL-atomic, so the thread patch is as safe as
    the loop-side one.

    Does NOT give up: gateway.stream_consumer is imported lazily on the first
    streamed turn, which on an idle gateway can be arbitrarily far after boot
    (observed 20 min). Polls fast for _RETRY_BUDGET_S, then slows to
    _RETRY_SLOW_INTERVAL_S and keeps trying until the modules land."""
    start = time.monotonic()
    slowed = False
    while True:
        if _patch_all():
            return
        if time.monotonic() - start < _RETRY_BUDGET_S:
            time.sleep(_RETRY_INTERVAL_S)
            continue
        if not slowed:
            slowed = True
            logger.info(
                "%s telegram consumer/adapter modules still absent after %.0fs; "
                "slowing to %.0fs polling and keeping trying (idle gateway)",
                _LOG, _RETRY_BUDGET_S, _RETRY_SLOW_INTERVAL_S,
            )
        time.sleep(_RETRY_SLOW_INTERVAL_S)


def _start_thread_retry() -> None:
    t = threading.Thread(target=_retry_patch_sync, name="tg-always-rich-retry", daemon=True)
    t.start()


def register(ctx) -> None:
    if not _patch_all():
        try:
            ctx.spawn_task(_retry_patch(ctx), name="tg-always-rich-retry")
        except Exception as e:  # noqa: BLE001  # spawn_task needs a loop; boot has none
            logger.warning("%s spawn_task failed (%s); using thread retry", _LOG, e)
            _start_thread_retry()
