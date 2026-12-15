"""Multi-channel fraud alert notifier (Telegram Bot & Discord Webhook) with batching and cooldown."""

import logging
import os
import time
from typing import Any

import requests

logger = logging.getLogger(__name__)

_DISCORD_COLOR_HIGH = 0xE74C3C
_DISCORD_COLOR_ZERODAY = 0xF39C12
_TOP_N = 5
_SECONDARY_TIERS = {"MEDIUM", "MEDIUM_ZERODAY", "ZERO-DAY"}
_ACTION_LABELS = {
    "BLOCK_CARD": "🔒 KHÓA THẺ TẠM THỜI (BLOCK_CARD)",
    "SEND_OTP": "📲 GỬI MÃ OTP XÁC MINH (SEND_OTP)",
}


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _amount(doc: dict[str, Any]) -> float:
    raw = doc.get("Amount", doc.get("amount", 0.0))
    return float(raw) if raw is not None else 0.0


def _tier(doc: dict[str, Any]) -> str:
    return str(doc.get("risk_tier") or doc.get("risk_level") or "UNKNOWN").upper()


def _fmt_score(val: Any) -> str:
    return f"{float(val):.3f}" if val is not None else "N/A"


class AlertNotifier:
    """Sends batch-aggregated, rate-limited fraud alerts to Telegram and/or Discord."""

    def __init__(
        self,
        enabled: bool = True,
        include_medium: bool = True,
        cooldown_sec: float = 10,
        telegram_token: str = "",
        telegram_chat_id: str = "",
        discord_webhook_url: str = "",
        timeout: int = 5,
    ):
        self.enabled = enabled
        self.include_medium = include_medium
        self.cooldown_sec = cooldown_sec
        self.telegram_token = (telegram_token or "").strip()
        self.telegram_chat_id = (telegram_chat_id or "").strip()
        self.discord_webhook_url = (discord_webhook_url or "").strip()
        self.timeout = timeout
        self._last_sent_ts: float | None = None

    @classmethod
    def from_env(cls) -> "AlertNotifier":
        include_raw = os.getenv("ALERT_INCLUDE_MEDIUM")
        include_medium = (
            _env_bool("ALERT_INCLUDE_ZERODAY", True)
            if include_raw is None or not include_raw.strip()
            else _env_bool("ALERT_INCLUDE_MEDIUM", True)
        )
        return cls(
            enabled=_env_bool("ALERT_ENABLED", True),
            include_medium=include_medium,
            cooldown_sec=float((os.getenv("ALERT_COOLDOWN_SEC") or "").strip() or "10"),
            telegram_token=os.getenv("TELEGRAM_BOT_TOKEN", ""),
            telegram_chat_id=os.getenv("TELEGRAM_CHAT_ID", ""),
            discord_webhook_url=os.getenv("DISCORD_WEBHOOK_URL", ""),
            timeout=int((os.getenv("ALERT_HTTP_TIMEOUT_SEC") or "").strip() or "5"),
        )

    def is_alertable(self, doc: dict[str, Any]) -> bool:
        tier = _tier(doc)
        return tier == "HIGH" or (self.include_medium and tier in _SECONDARY_TIERS)

    def format_message(self, alert_docs: list[dict[str, Any]]) -> str:
        if len(alert_docs) == 1:
            d = alert_docs[0]
            tier = _tier(d)
            prefix = "[DEGRADED_MODE] " if d.get("degraded_mode") is True else ""
            if tier == "HIGH":
                header = f"🚨 {prefix}CẢNH BÁO GIAN LẬN [HIGH]"
            elif tier == "MEDIUM":
                header = f"🟠 {prefix}CẢNH BÁO NGHI NGỜ [MEDIUM]"
            else:
                header = f"🟠 {prefix}NGHI NGỜ ZERO-DAY [{tier}]"

            action = d.get("recommended_action") or ("BLOCK_CARD" if tier == "HIGH" else "SEND_OTP")
            action_label = _ACTION_LABELS.get(action, action)
            score_line = f"• Fraud Score (RF): {_fmt_score(d.get('fraud_score'))}"
            if d.get("anomaly_score") is not None:
                score_line += f" | Anomaly Score (IF): {_fmt_score(d.get('anomaly_score'))}"

            lines = [header, f"• Mã GD: {d.get('transaction_id', 'N/A')}"]
            if d.get("run_id"):
                lines.append(f"• Run ID: {d['run_id']}")
            if d.get("model_version"):
                lines.append(f"• Model: {d['model_version']}")
            lines.append(f"• Số tiền: ${_amount(d):,.2f}")
            lines.append(score_line)
            lines.append(f"• Đề xuất: {action_label}")
            if d.get("latency_ms") is not None:
                lines.append(f"• Độ trễ xử lý: {float(d['latency_ms']):.0f} ms")
            return "\n".join(lines)

        n_high = sum(1 for d in alert_docs if _tier(d) == "HIGH")
        n_medium = sum(1 for d in alert_docs if _tier(d) in _SECONDARY_TIERS)
        n_degraded = sum(1 for d in alert_docs if d.get("degraded_mode") is True)
        total_amt = sum(_amount(d) for d in alert_docs)
        ranked = sorted(
            alert_docs,
            key=lambda d: (
                0 if _tier(d) == "HIGH" else 1,
                -float(d.get("fraud_score") or 0.0),
                -float(d.get("anomaly_score") or 0.0),
            ),
        )[:_TOP_N]

        lines = [
            f"🚨 TỔNG HỢP CẢNH BÁO BATCH ({len(alert_docs)} GD rủi ro)",
            f"• Phân loại: HIGH: {n_high} | MEDIUM/ZERO-DAY: {n_medium}",
        ]
        if n_degraded > 0:
            lines.append(f"• ⚠️ Chế độ dự phòng (DEGRADED_MODE): {n_degraded} GD")
        lines.append(f"• Tổng tiền rủi ro: ${total_amt:,.2f}")
        lines.append(f"• Top {len(ranked)} giao dịch nguy hiểm nhất:")

        for idx, d in enumerate(ranked, 1):
            tier = _tier(d)
            degraded_tag = "[DEGRADED] " if d.get("degraded_mode") is True else ""
            action = d.get("recommended_action") or ("BLOCK_CARD" if tier == "HIGH" else "SEND_OTP")
            model_tag = f" ({d['model_version']})" if d.get("model_version") else ""
            if_part = f" | IF={_fmt_score(d['anomaly_score'])}" if d.get("anomaly_score") is not None else ""
            lines.append(
                f"{idx}. {degraded_tag}[{tier}] {d.get('transaction_id', 'N/A')}{model_tag} | "
                f"${_amount(d):,.2f} | RF={_fmt_score(d.get('fraud_score'))}{if_part} → {action}"
            )
        return "\n".join(lines)

    def _send_telegram(self, msg: str) -> bool:
        if not (self.telegram_token and self.telegram_chat_id):
            return False
        url = f"https://api.telegram.org/bot{self.telegram_token}/sendMessage"
        try:
            resp = requests.post(
                url,
                json={"chat_id": self.telegram_chat_id, "text": msg},
                timeout=self.timeout,
            )
        except requests.RequestException as exc:
            # Never log exc message/URL because it contains the bot token.
            logger.warning("Telegram alert error: %s", type(exc).__name__)
            return False
        if resp.ok:
            return True
        logger.warning("Telegram alert failed with HTTP %s", resp.status_code)
        return False

    def _send_discord(self, msg: str, has_high: bool) -> bool:
        if not self.discord_webhook_url:
            return False
        payload = {
            "embeds": [
                {
                    "title": "🚨 Cảnh báo Gian lận" if has_high else "🟠 Cảnh báo Nghi ngờ / Zero-Day",
                    "description": msg,
                    "color": _DISCORD_COLOR_HIGH if has_high else _DISCORD_COLOR_ZERODAY,
                }
            ]
        }
        try:
            resp = requests.post(self.discord_webhook_url, json=payload, timeout=self.timeout)
        except requests.RequestException as exc:
            # Never log exc message/URL because it contains the webhook secret.
            logger.warning("Discord alert error: %s", type(exc).__name__)
            return False
        if resp.ok:
            return True
        logger.warning("Discord alert failed with HTTP %s", resp.status_code)
        return False

    def deliver_batch(self, docs: list[dict[str, Any]]) -> str:
        """Send batch alerts and return 'sent', 'skipped', or 'failed'."""
        if not self.enabled or not docs:
            return "skipped"
        alert_docs = [d for d in docs if self.is_alertable(d)]
        if not alert_docs:
            return "skipped"
        if not ((self.telegram_token and self.telegram_chat_id) or self.discord_webhook_url):
            logger.warning("Alert skipped: no Telegram or Discord channel configured")
            return "skipped"

        now = time.monotonic()
        if self.cooldown_sec > 0 and self._last_sent_ts is not None and (now - self._last_sent_ts) < self.cooldown_sec:
            logger.info("Alert skipped due to cooldown (%.1fs remaining)", self.cooldown_sec - (now - self._last_sent_ts))
            return "skipped"

        msg = self.format_message(alert_docs)
        has_high = any(_tier(d) == "HIGH" for d in alert_docs)
        tg_ok = self._send_telegram(msg)
        dc_ok = self._send_discord(msg, has_high)
        if tg_ok or dc_ok:
            self._last_sent_ts = now
            return "sent"
        return "failed"

    def notify_batch(self, docs: list[dict[str, Any]]) -> bool:
        return self.deliver_batch(docs) == "sent"
