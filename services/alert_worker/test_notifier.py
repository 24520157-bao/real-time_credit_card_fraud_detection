"""Unit, worker-integration, and optional live-delivery tests for AlertNotifier."""

import contextlib
import io
import os
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import requests

HERE = str(Path(__file__).resolve().parent)
if HERE not in sys.path:
    sys.path.insert(0, HERE)

from app import send_alerts
from notifier import AlertNotifier


def _make_alert(
    tid: str,
    risk_tier: str = "HIGH",
    amount: float = 100.0,
    fraud_score: float = 0.9,
    model_version: str = "rf_v2",
    run_id: str = "demo-01",
    anomaly_score: float | None = None,
    recommended_action: str | None = None,
    degraded_mode: bool = False,
    latency_ms: float | None = None,
) -> dict:
    return {
        "transaction_id": tid,
        "run_id": run_id,
        "model_version": model_version,
        "amount": amount,
        "fraud_score": fraud_score,
        "anomaly_score": anomaly_score,
        "risk_tier": risk_tier,
        "recommended_action": recommended_action,
        "degraded_mode": degraded_mode,
        "latency_ms": latency_ms,
        "event_timestamp": 1734150000.0,
    }


def _resp(ok: bool = True, status_code: int = 200) -> MagicMock:
    mock = MagicMock()
    mock.ok = ok
    mock.status_code = status_code
    return mock


def test_skip_when_disabled():
    with patch("notifier.requests.post") as mock_post:
        disabled = AlertNotifier(
            enabled=False,
            telegram_token="tok",
            telegram_chat_id="123",
            discord_webhook_url="https://discord.test/wh",
        )
        assert disabled.deliver_batch([_make_alert("TXN-1")]) == "skipped"

        no_medium = AlertNotifier(
            enabled=True,
            include_medium=False,
            telegram_token="tok",
            telegram_chat_id="123",
        )
        low_and_med = [
            _make_alert("TXN-2", risk_tier="LOW", fraud_score=0.05),
            _make_alert("TXN-3", risk_tier="MEDIUM", fraud_score=0.55),
            _make_alert("TXN-4", risk_tier="MEDIUM_ZERODAY", fraud_score=0.12, anomaly_score=0.85),
        ]
        assert no_medium.deliver_batch(low_and_med) == "skipped"
        assert mock_post.call_count == 0


def test_single_high_medium_zeroday_and_degraded_formats():
    with patch("notifier.requests.post", return_value=_resp(status_code=204)) as mock_post:
        notifier = AlertNotifier(
            cooldown_sec=0,
            telegram_token="tok",
            telegram_chat_id="123",
            discord_webhook_url="https://discord.test/wh",
        )
        assert notifier.deliver_batch([
            _make_alert("TXN-H1", risk_tier="HIGH", amount=2450.5, fraud_score=0.873, recommended_action="BLOCK_CARD", latency_ms=125.0)
        ]) == "sent"
        tg_text = mock_post.call_args_list[0].kwargs["json"]["text"]
        dc_embed = mock_post.call_args_list[1].kwargs["json"]["embeds"][0]
        assert "[HIGH]" in tg_text and "TXN-H1" in tg_text and "$2,450.50" in tg_text and "BLOCK_CARD" in tg_text
        assert "Fraud Score (RF): 0.873" in tg_text and "125 ms" in tg_text
        assert dc_embed["color"] == 0xE74C3C

        mock_post.reset_mock()
        assert notifier.deliver_batch([
            _make_alert("TXN-M1", risk_tier="MEDIUM", amount=320.0, fraud_score=0.52)
        ]) == "sent"
        tg_med = mock_post.call_args_list[0].kwargs["json"]["text"]
        dc_med = mock_post.call_args_list[1].kwargs["json"]["embeds"][0]
        assert "[MEDIUM]" in tg_med and "SEND_OTP" in tg_med and "Anomaly Score" not in tg_med
        assert dc_med["color"] == 0xF39C12

        mock_post.reset_mock()
        zd = _make_alert(
            "TXN-Z1",
            risk_tier="MEDIUM_ZERODAY",
            model_version="hybrid_v3",
            amount=1500.0,
            fraud_score=0.15,
            anomaly_score=0.82,
            recommended_action="SEND_OTP",
            degraded_mode=True,
        )
        assert notifier.deliver_batch([zd]) == "sent"
        tg_zd = mock_post.call_args_list[0].kwargs["json"]["text"]
        assert "[DEGRADED_MODE]" in tg_zd and "ZERO-DAY" in tg_zd
        assert "Rule Score (Fallback): 0.150" in tg_zd and "Anomaly Score (IF): 0.820" in tg_zd


def test_batch_aggregation_message():
    alerts = (
        [_make_alert(f"TXN-H{i}", risk_tier="HIGH", amount=100.0 + i * 10, fraud_score=0.50 + i * 0.05, degraded_mode=(i == 7)) for i in range(8)]
        + [_make_alert(f"TXN-M{i}", risk_tier="MEDIUM", amount=200.0, fraud_score=0.95) for i in range(2)]
        + [_make_alert(f"TXN-Z{i}", risk_tier="MEDIUM_ZERODAY", model_version="hybrid_v3", amount=200.0, fraud_score=0.99, anomaly_score=0.90) for i in range(2)]
    )
    expected_total = sum(a["amount"] for a in alerts)

    with patch("notifier.requests.post", return_value=_resp()) as mock_post:
        notifier = AlertNotifier(cooldown_sec=0, telegram_token="tok", telegram_chat_id="123")
        assert notifier.deliver_batch(alerts) == "sent"
        assert mock_post.call_count == 1

        text = mock_post.call_args.kwargs["json"]["text"]
        assert "HIGH: 8 | MEDIUM/ZERO-DAY: 4" in text
        assert "DEGRADED_MODE" in text
        assert f"${expected_total:,.2f}" in text

        ranked_lines = [
            ln for ln in text.splitlines() if ln.startswith(("1. ", "2. ", "3. ", "4. ", "5. ", "6. "))
        ]
        assert len(ranked_lines) == 5
        assert "TXN-H7" in ranked_lines[0] and "[DEGRADED]" in ranked_lines[0]
        assert all("[HIGH]" in ln for ln in ranked_lines)

        # Pure zero-day batch ranks by anomaly_score first (not RF fraud_score)
        zd_batch = [
            _make_alert("TXN-ZD-WEAK", risk_tier="MEDIUM_ZERODAY", fraud_score=0.28, anomaly_score=0.61),
            _make_alert("TXN-ZD-TOP", risk_tier="MEDIUM_ZERODAY", fraud_score=0.03, anomaly_score=0.95),
            *[_make_alert(f"TXN-ZD-M{i}", risk_tier="MEDIUM_ZERODAY", fraud_score=0.20, anomaly_score=0.70 + i * 0.02) for i in range(4)],
        ]
        assert notifier.deliver_batch(zd_batch) == "sent"
        zd_text = mock_post.call_args.kwargs["json"]["text"]
        zd_lines = [ln for ln in zd_text.splitlines() if ln.startswith(("1. ", "2. ", "3. ", "4. ", "5. "))]
        assert len(zd_lines) == 5
        assert "TXN-ZD-TOP" in zd_lines[0]
        assert "TXN-ZD-WEAK" not in zd_text


def test_cooldown_blocks_spam():
    buf = io.StringIO()
    with (
        patch("notifier.requests.post", return_value=_resp()) as mock_post,
        patch("notifier.time.monotonic", side_effect=[5.0, 10.5, 16.0, 16.2]),
        contextlib.redirect_stdout(buf),
    ):
        notifier = AlertNotifier(cooldown_sec=10, telegram_token="tok", telegram_chat_id="123")
        # 1st send records _last_sent_ts=5.0 after HTTP completes
        assert notifier.deliver_batch([_make_alert("TXN-1")]) == "sent"
        assert notifier._last_sent_ts == 5.0
        # 5.5s later -> still inside 10s cooldown, prints log to stdout
        assert notifier.deliver_batch([_make_alert("TXN-2")]) == "skipped"
        assert "Alert skipped due to cooldown" in buf.getvalue()
        # 11s after 1st send -> allowed, updates _last_sent_ts after HTTP
        assert notifier.deliver_batch([_make_alert("TXN-3")]) == "sent"
        assert notifier._last_sent_ts == 16.2
        assert mock_post.call_count == 2


def test_fault_tolerance_and_no_secret_leak():
    def _telegram_fails_discord_ok(url, **kwargs):
        if "api.telegram.org" in url:
            raise requests.ConnectionError("Failed https://api.telegram.org/botSECRET_TOKEN/sendMessage")
        return _resp(ok=True, status_code=204)

    buf = io.StringIO()
    with (
        patch("notifier.requests.post", side_effect=_telegram_fails_discord_ok),
        contextlib.redirect_stdout(buf),
    ):
        notifier = AlertNotifier(
            telegram_token="SECRET_TOKEN",
            telegram_chat_id="123",
            discord_webhook_url="https://discord.test/wh",
        )
        assert notifier.deliver_batch([_make_alert("TXN-1")]) == "sent"
    assert "SECRET_TOKEN" not in buf.getvalue() and "ConnectionError" in buf.getvalue()

    with patch("notifier.requests.post", return_value=_resp(ok=False, status_code=429)):
        rate_limited = AlertNotifier(
            telegram_token="tok",
            telegram_chat_id="123",
            discord_webhook_url="https://discord.test/wh",
        )
        assert rate_limited.deliver_batch([_make_alert("TXN-2")]) == "failed"
        assert rate_limited._last_sent_ts is None


def test_send_alerts_worker_contract_and_from_env():
    with patch.dict(
        os.environ,
        {
            "ALERT_ENABLED": "false",
            "ALERT_INCLUDE_ZERODAY": "false",
            "ALERT_COOLDOWN_SEC": "15",
            "TELEGRAM_BOT_TOKEN": "t",
            "TELEGRAM_CHAT_ID": "c",
            "DISCORD_WEBHOOK_URL": "",
        },
        clear=False,
    ):
        env_notifier = AlertNotifier.from_env()
        assert env_notifier.enabled is False
        assert env_notifier.include_medium is False
        assert env_notifier.cooldown_sec == 15.0
        assert send_alerts([_make_alert("TXN-SKIP")], notifier=env_notifier) is True

    with patch.dict(
        os.environ,
        {
            "ALERT_COOLDOWN_SEC": "",
            "ALERT_HTTP_TIMEOUT_SEC": "  ",
        },
        clear=False,
    ):
        blank_env_notifier = AlertNotifier.from_env()
        assert blank_env_notifier.cooldown_sec == 10.0
        assert blank_env_notifier.timeout == 5

    with (
        patch("notifier.requests.post", return_value=_resp(ok=True, status_code=200)),
        patch("notifier.time.monotonic", side_effect=[100.0, 101.0]),
    ):
        cd_notifier = AlertNotifier(cooldown_sec=10, telegram_token="tok", telegram_chat_id="123")
        assert send_alerts([_make_alert("TXN-SENT")], notifier=cd_notifier) is True
        assert send_alerts([_make_alert("TXN-CD")], notifier=cd_notifier) is True

    with patch("notifier.requests.post", return_value=_resp(ok=False, status_code=429)):
        failing_notifier = AlertNotifier(telegram_token="tok", telegram_chat_id="123")
        assert send_alerts([_make_alert("TXN-FAIL")], notifier=failing_notifier) is False


def test_live_send():
    import pytest

    if os.getenv("RUN_LIVE_ALERT_TESTS") != "1":
        pytest.skip("Set RUN_LIVE_ALERT_TESTS=1 to run live delivery test")

    try:
        from dotenv import load_dotenv

        load_dotenv()
    except ImportError:
        pass

    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    discord_url = os.getenv("DISCORD_WEBHOOK_URL", "").strip()

    if not ((token and chat_id) or discord_url):
        pytest.skip("Chưa cấu hình TELEGRAM_BOT_TOKEN/TELEGRAM_CHAT_ID hoặc DISCORD_WEBHOOK_URL trong .env")

    notifier = AlertNotifier(
        enabled=True,
        include_medium=True,
        cooldown_sec=0,
        telegram_token=token,
        telegram_chat_id=chat_id,
        discord_webhook_url=discord_url,
    )
    high_alert = _make_alert(
        "TXN-LIVE-HIGH",
        risk_tier="HIGH",
        amount=2450.50,
        fraud_score=0.8732,
        recommended_action="BLOCK_CARD",
        latency_ms=320.0,
    )
    zd_degraded = _make_alert(
        "TXN-LIVE-ZD",
        risk_tier="MEDIUM_ZERODAY",
        model_version="hybrid_v3",
        amount=1620.00,
        fraud_score=0.2120,
        anomaly_score=0.8400,
        recommended_action="SEND_OTP",
        degraded_mode=True,
        latency_ms=285.0,
    )
    assert notifier.deliver_batch([high_alert]) == "sent"
    assert notifier.deliver_batch([zd_degraded]) == "sent"


if __name__ == "__main__":
    test_skip_when_disabled()
    test_single_high_medium_zeroday_and_degraded_formats()
    test_batch_aggregation_message()
    test_cooldown_blocks_spam()
    test_fault_tolerance_and_no_secret_leak()
    test_send_alerts_worker_contract_and_from_env()
    print("test_notifier.py: ALL PASSED")
