"""Discord outcome-notification module — posts lifecycle replies to the
original alert message (entry filled, TP hits, SL, close).

Discord webhooks don't natively support 'reply to message', but they let
us post into the same channel as the original alert. We embed a
'jump to alert' link in each notification so the operator can navigate
back to the parent — visually threading them together.

Idempotency: each (dedup_key, event_name) pair is recorded in the
discord_messages.events_notified column, so a reconciler tick replay
won't double-ping. The first record-and-post call wins; subsequent
ones short-circuit.

Failure semantics: every external call is wrapped — the reconciler
must NEVER crash because Discord is degraded. Failures are logged
but never raised.
"""
from __future__ import annotations

import asyncio
import logging
from typing import Any

import httpx

log = logging.getLogger(__name__)


# Maps the reconciler's internal event names to their Discord display.
# Each entry: (emoji, label, color_hex). Color is used as the embed
# accent so wins/losses are visually distinguishable at a glance.
_EVENT_DISPLAY: dict[str, tuple[str, str, int]] = {
    "entry_filled":   ("✅", "ENTRY FILLED",        0x60a5fa),  # blue
    "tp1_hit":        ("🎯", "TP1 HIT",             0x34d399),  # green
    "tp2_hit":        ("🎯", "TP2 HIT",             0x10b981),  # green
    "tp3_hit":        ("🌟", "TP3 HIT — FULL RUN",  0xfbbf24),  # gold
    "sl_to_be":       ("🛡", "SL → BE",             0xa78bfa),  # purple
    "sl_hit":         ("🛑", "SL HIT",              0xf87171),  # red
    "sl_at_be_hit":   ("🛡", "RUNNER REVERSED → BE", 0x94a3b8), # gray
    "manual_close":   ("🔒", "MANUALLY CLOSED",     0x9ca3af),  # gray
    "unfilled_expired": ("⌛", "LIMIT EXPIRED",     0x6b7280),  # gray
}


def _build_jump_url(channel_id: str | None, guild_id: str | None,
                     message_id: str) -> str | None:
    """Construct a Discord 'jump to message' URL the operator can click.
    Returns None if required IDs missing — caller will fall back to
    embedding the message ID textually."""
    if not message_id or not channel_id:
        return None
    # @me is Discord's special guild-id placeholder for DMs; for normal
    # server channels we need the actual guild_id.
    g = guild_id or "@me"
    return f"https://discord.com/channels/{g}/{channel_id}/{message_id}"


def _format_outcome_payload(event: str, alert_info: dict[str, Any],
                              extras: dict[str, Any],
                              jump_url: str | None) -> dict[str, Any]:
    """Render the Discord payload for an outcome event. Uses a slim
    embed (color-coded by event class) with the symbol/side/TF as title
    and the extras as fields."""
    emoji, label, color = _EVENT_DISPLAY.get(event, ("📌", event.upper(), 0x64748b))
    symbol = alert_info.get("symbol", "?")
    side = (alert_info.get("side") or "?").upper()
    tf = alert_info.get("timeframe", "?")
    title = f"{emoji} {label} — {symbol} {side} [{tf}]"

    fields: list[dict[str, Any]] = []
    for key, val in extras.items():
        if val is None or val == "":
            continue
        fields.append({"name": key, "value": str(val), "inline": True})

    description_parts: list[str] = []
    if jump_url:
        description_parts.append(f"[↳ Jump to original alert]({jump_url})")
    description = "\n".join(description_parts) if description_parts else None

    embed: dict[str, Any] = {"title": title, "color": color}
    if description:
        embed["description"] = description
    if fields:
        embed["fields"] = fields
    return {"embeds": [embed]}


async def _post_webhook(webhook_url: str, payload: dict[str, Any]) -> bool:
    """Fire-and-don't-retry POST to a Discord webhook. Returns True on
    success. NEVER raises — reconciler stability comes first."""
    try:
        async with httpx.AsyncClient(timeout=10) as c:
            r = await c.post(webhook_url, json=payload)
        if r.status_code >= 400:
            log.warning("Discord notify HTTP %s: %s", r.status_code, r.text[:200])
            return False
        return True
    except Exception as e:
        log.warning("Discord notify failed: %s", e)
        return False


async def notify_outcome(store: Any, alert_dedup_key: str, event: str,
                           alert_info: dict[str, Any] | None = None,
                           extras: dict[str, Any] | None = None) -> bool:
    """Post a threaded outcome notification for an alert.

    Args:
        store: dashboard_store (Store) with the discord_messages helpers.
        alert_dedup_key: which alert this outcome belongs to.
        event: one of the keys in _EVENT_DISPLAY (or arbitrary).
        alert_info: symbol/side/timeframe for the embed title. If None
            we still post but with placeholder text.
        extras: arbitrary key/value pairs rendered as inline fields
            (price, qty, R, etc.).

    Returns True if a notification was sent, False if skipped (no
    discord_messages record, duplicate event, post failed).

    Idempotent — repeat calls for the same (dedup_key, event) are no-ops.
    """
    msg = store.get_discord_message(alert_dedup_key)
    if not msg:
        # Alert pre-dates the discord_messages table OR Discord post
        # failed at fire-time. Either way nothing to reply to.
        return False
    # Atomic claim — only one caller succeeds for a given event.
    if not store.mark_discord_event_notified(alert_dedup_key, event):
        return False

    jump_url = _build_jump_url(
        channel_id=msg.get("channel_id"),
        guild_id=msg.get("guild_id"),
        message_id=msg.get("message_id"),
    )
    payload = _format_outcome_payload(
        event=event,
        alert_info=alert_info or {},
        extras=extras or {},
        jump_url=jump_url,
    )
    ok = await _post_webhook(msg["webhook_url"], payload)
    if not ok:
        # Roll back the events_notified claim so a future retry can
        # post the notification. We do this by reading the current
        # set, removing the event, and writing back.
        try:
            row = store.get_discord_message(alert_dedup_key)
            if row:
                events = row["events_notified"] - {event}
                with store._conn() as c:
                    c.execute(
                        "UPDATE discord_messages SET events_notified = ? "
                        "WHERE alert_dedup_key = ?",
                        [",".join(sorted(events)), alert_dedup_key]
                    )
        except Exception:
            log.exception("notify_outcome: rollback failed for %s/%s",
                            alert_dedup_key, event)
    return ok


def notify_outcome_sync(store: Any, alert_dedup_key: str, event: str,
                         alert_info: dict[str, Any] | None = None,
                         extras: dict[str, Any] | None = None) -> None:
    """Fire-and-forget wrapper for callers without an event loop (or that
    don't want to await). Schedules notify_outcome on the running loop
    if one exists; falls back to asyncio.run for sync contexts.

    NEVER raises — the reconciler's stability is more important than
    delivering a notification."""
    try:
        loop = asyncio.get_running_loop()
        loop.create_task(notify_outcome(
            store, alert_dedup_key, event, alert_info, extras))
    except RuntimeError:
        # No running loop — sync context. Spin one up for a one-shot.
        try:
            asyncio.run(notify_outcome(
                store, alert_dedup_key, event, alert_info, extras))
        except Exception:
            log.exception("notify_outcome_sync: dispatch failed for %s/%s",
                            alert_dedup_key, event)
    except Exception:
        log.exception("notify_outcome_sync: unexpected error for %s/%s",
                        alert_dedup_key, event)
