import sys
import time
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from fastapi.testclient import TestClient

SERVICE_DIR = Path(__file__).resolve().parents[1]
if str(SERVICE_DIR) not in sys.path:
    sys.path.insert(0, str(SERVICE_DIR))

from config import Settings  # noqa: E402
from engine import RiskAssessmentEngine  # noqa: E402
from kafka_worker import KafkaRiskWorker  # noqa: E402
from market_anomaly import MarketAnomalyDetector  # noqa: E402
from model import IsolationForestRiskModel  # noqa: E402
from portfolio_intel import PortfolioIntelligenceAnalyzer  # noqa: E402
from storage import RiskStorage  # noqa: E402


@pytest.fixture
def isolated_engine(tmp_path):
    cfg = Settings(
        db_path=str(tmp_path / "risk.db"),
        model_path=str(tmp_path / "model.joblib"),
        kafka_enabled=False,
    )
    storage = RiskStorage(cfg.db_path)
    model = IsolationForestRiskModel(cfg.model_path)
    engine = RiskAssessmentEngine(settings=cfg, storage=storage, ml_model=model)
    market_detector = MarketAnomalyDetector(settings=cfg, storage=storage)
    portfolio_analyzer = PortfolioIntelligenceAnalyzer(settings=cfg, storage=storage)
    return cfg, storage, model, engine, market_detector, portfolio_analyzer


# ── Module A Tests ────────────────────────────────────────────────────


def test_normal_order_scores_low_and_allows(isolated_engine):
    _, storage, _, engine, _, _ = isolated_engine
    res = engine.assess_transaction(
        event_id="evt-1",
        order_id="ORD-001",
        user_id="USR-001",
        symbol="AAPL",
        order_type="BUY",
        quantity=5,
        price=185.0,
        reference_price=185.0,
        source="TEST",
        persist=True,
    )
    assert res["orderId"] == "ORD-001"
    assert res["userId"] == "USR-001"
    assert 0.0 <= res["riskScore"] < 0.40
    assert res["riskLevel"] == "LOW"
    assert res["action"] == "ALLOW"
    assert res["duplicate"] is False
    assert storage.get_assessment_by_event_or_order("evt-1", "ORD-001") is not None


def test_suspicious_order_triggers_high_risk_flags_and_frequency(isolated_engine):
    _, _, _, engine, _, _ = isolated_engine
    base_ts = time.time()

    for i in range(6):
        engine.assess_transaction(
            event_id=f"evt-base-{i}",
            order_id=f"ORD-BASE-{i}",
            user_id="USR-999",
            symbol="AAPL",
            order_type="BUY" if i % 2 == 0 else "SELL",
            quantity=3,
            price=185.0,
            event_timestamp=base_ts - 20 + i,
            reference_price=185.0,
            persist=True,
        )

    spike = engine.assess_transaction(
        event_id="evt-spike-1",
        order_id="ORD-SPIKE-1",
        user_id="USR-999",
        symbol="AAPL",
        order_type="BUY",
        quantity=500,
        price=220.0,
        event_timestamp=base_ts,
        reference_price=185.0,
        persist=True,
    )

    assert spike["riskLevel"] == "HIGH"
    assert spike["riskScore"] >= 0.75
    assert spike["action"] == "FLAG_FOR_REVIEW"
    assert "UNUSUAL_ORDER_VALUE" in spike["flags"]
    assert "HIGH_TRADING_FREQUENCY" in spike["flags"]
    assert "PRICE_DEVIATION_ANOMALY" in spike["flags"]
    assert "VOLUME_ANOMALY" in spike["flags"]
    assert len(spike["reasons"]) >= 3


def test_idempotency_prevents_duplicate_processing(isolated_engine):
    cfg, storage, _, engine, market_detector, _ = isolated_engine
    worker = KafkaRiskWorker(settings=cfg, engine=engine, market_detector=market_detector)

    payload = {
        "eventId": "evt-dup-100",
        "orderId": "ORD-100",
        "userId": "USR-100",
        "symbol": "MSFT",
        "type": "BUY",
        "quantity": 4,
        "price": 410.0,
    }
    first = worker.handle_raw_message(payload, source="KAFKA")
    second = worker.handle_raw_message(payload, source="KAFKA")

    assert first is not None and first["duplicate"] is False
    assert second is not None and second["duplicate"] is True
    assert worker.processed_count == 1
    assert worker.duplicate_count == 1
    assert len(storage.list_assessments(user_id="USR-100")) == 1


# ── Module B1 Tests: Market Anomaly Detection ─────────────────────────


def test_market_anomaly_detects_price_jump_deviation_volatility_and_volume(isolated_engine):
    _, storage, _, _, detector, _ = isolated_engine
    base_ts = time.time() - 100

    normal_prices = [185.0, 185.2, 184.9, 185.1, 185.3, 185.0, 185.2, 184.8, 185.1, 185.0, 185.2, 185.1]
    for idx, p in enumerate(normal_prices):
        res = detector.process_price_event(
            symbol="AAPL",
            price=p,
            volume=1000.0 + (idx % 3) * 50.0,
            event_id=f"mkt-norm-{idx}",
            event_ts=base_ts + idx * 2,
        )
        assert res["duplicate"] is False

    # Inject abrupt surge + volume spike
    spike_res = detector.process_price_event(
        symbol="AAPL",
        price=215.0,
        volume=15000.0,
        event_id="mkt-spike-1",
        event_ts=base_ts + 40,
    )
    alert_types = {a["anomalyType"] for a in spike_res["alerts"]}
    assert "UNUSUAL_PRICE_MOVEMENT" in alert_types
    assert "PRICE_DEVIATION_FROM_AVERAGE" in alert_types
    assert "ABNORMAL_VOLATILITY" in alert_types
    assert "SUDDEN_VOLUME_SPIKE" in alert_types

    # Verify alert structure & SQLite persistence
    saved_alerts = storage.list_market_alerts(symbol="AAPL")
    assert len(saved_alerts) >= 4
    sample = saved_alerts[0]
    assert sample["symbol"] == "AAPL"
    assert sample["observedPrice"] == 215.0
    assert sample["severity"] in {"MEDIUM", "HIGH"}
    assert sample["explanation"]

    # Verify idempotency for duplicate market eventId
    dup_res = detector.process_price_event(
        symbol="AAPL",
        price=215.0,
        volume=15000.0,
        event_id="mkt-spike-1",
        event_ts=base_ts + 40,
    )
    assert dup_res["duplicate"] is True


def test_market_anomaly_handles_missing_volume_without_inventing(isolated_engine):
    _, _, _, _, detector, _ = isolated_engine
    res = detector.process_price_event(
        symbol="MSFT",
        price=415.0,
        volume=None,
        event_id="mkt-novol-1",
    )
    assert any("volume" in u.lower() for u in res["unavailableInputs"])
    assert res["alerts"] == []


# ── Module B2 Tests: Portfolio Intelligence ───────────────────────────


def test_portfolio_intelligence_computes_exposure_volatility_drawdown_and_insights(isolated_engine):
    _, _, _, _, detector, analyzer = isolated_engine
    base_ts = time.time() - 200

    # Feed 14 ticks for AAPL & GOOGL so volatility and drawdown are computable
    aapl_series = [180, 182, 185, 183, 181, 179, 176, 178, 180, 184, 172, 188, 170, 192]
    googl_series = [170, 171, 170.5, 171.2, 171.0, 170.8, 171.1, 171.5, 171.2, 171.8, 171.4, 172.0, 171.6, 172.2]
    for i, (ap, gp) in enumerate(zip(aapl_series, googl_series)):
        detector.process_price_event(symbol="AAPL", price=float(ap), event_id=f"p-a-{i}", event_ts=base_ts + i * 2)
        detector.process_price_event(symbol="GOOGL", price=float(gp), event_id=f"p-g-{i}", event_ts=base_ts + i * 2)

    report = analyzer.analyze(
        user_id="USR-PORT-1",
        cash_balance=1000.0,
        holdings=[
            {"symbol": "AAPL", "quantity": 50, "currentValue": 9600.0, "invested": 9000.0},
            {"symbol": "GOOGL", "quantity": 5, "currentValue": 861.0, "invested": 850.0},
        ],
        data_source="TEST",
    )

    assert report["totalPortfolioValue"] == pytest.approx(11461.0)
    assert report["holdingsValue"] == pytest.approx(10461.0)
    assert report["unrealizedPnl"] == pytest.approx(611.0)
    assert report["assetAllocation"]["equitiesPct"] > 90.0
    assert report["assetAllocation"]["cashPct"] < 10.0
    assert report["topHoldingSymbol"] == "AAPL"
    assert report["concentrationRisk"] == "HIGH"
    assert report["historicalVolatilityPct"] is not None
    assert report["maxDrawdownPct"] is not None and report["maxDrawdownPct"] < 0
    assert any(ind["code"] == "SINGLE_STOCK_CONCENTRATION" for ind in report["riskIndicators"])
    assert any(ind["code"] == "SECTOR_DOMINANCE" for ind in report["riskIndicators"])
    assert any(ind["code"] == "HIGH_RISK_CONTRIBUTOR" for ind in report["riskIndicators"])


def test_portfolio_intelligence_identifies_missing_inputs_honestly(isolated_engine):
    _, _, _, _, _, analyzer = isolated_engine

    # No market ticks for XYZ and cashBalance=None -> must report unavailable inputs & keep null metrics
    report = analyzer.analyze(
        user_id="USR-HONEST",
        cash_balance=None,
        holdings=[
            {"symbol": "XYZ", "quantity": 10, "currentValue": 1000.0, "invested": 900.0},
        ],
    )

    assert report["cashBalance"] is None
    assert report["assetAllocation"]["cashPct"] is None
    assert report["historicalVolatilityPct"] is None
    assert report["maxDrawdownPct"] is None
    assert report["sectorConcentration"][0]["sector"] == "UNKNOWN"
    joined = " ".join(report["unavailableInputs"]).lower()
    assert "cashbalance" in joined
    assert "xyz" in joined
    assert "historicalvolatilitypct" in joined


def test_fastapi_endpoints_module_a_and_b(tmp_path, monkeypatch):
    monkeypatch.setenv("AI_DB_PATH", str(tmp_path / "api_risk.db"))
    monkeypatch.setenv("AI_MODEL_PATH", str(tmp_path / "api_model.joblib"))
    monkeypatch.setenv("AI_KAFKA_ENABLED", "false")

    import importlib
    import config
    import main

    importlib.reload(config)
    importlib.reload(main)

    # Mock upstream Portfolio Service + User Service calls
    mock_port_resp = MagicMock()
    mock_port_resp.json.return_value = {
        "userId": "USR-API-1",
        "totalInvested": 3700.0,
        "currentValue": 4000.0,
        "totalPnl": 300.0,
        "totalPnlPercent": 8.11,
        "holdings": [
            {"symbol": "AAPL", "quantity": 20, "currentValue": 4000.0, "invested": 3700.0, "pnl": 300.0, "pnlPercent": 8.11}
        ],
    }
    mock_port_resp.raise_for_status.return_value = None

    mock_user_resp = MagicMock()
    mock_user_resp.ok = True
    mock_user_resp.json.return_value = {"id": "USR-API-1", "walletBalance": 6000.0}

    monkeypatch.setattr(
        "portfolio_intel.requests.get",
        lambda url, timeout=5.0: mock_port_resp if "8084" in url else mock_user_resp,
    )

    with TestClient(main.app) as client:
        r_health = client.get("/health")
        assert r_health.status_code == 200
        assert r_health.json()["status"] == "UP"

        # Module A check
        r_assess = client.post(
            "/api/v1/ai/assess-order",
            json={
                "eventId": "evt-api-1",
                "orderId": "ORD-API-1",
                "userId": "USR-API-1",
                "symbol": "TSLA",
                "type": "BUY",
                "quantity": 400,
                "price": 250.0,
                "referencePrice": 220.0,
            },
        )
        assert r_assess.status_code == 200
        assert r_assess.json()["riskLevel"] == "HIGH"

        # Module B1 check
        for i, p in enumerate([185.0, 185.2, 185.1, 185.0, 185.3, 185.1, 225.0]):
            r_mkt = client.post(
                "/api/v1/ai/market/analyze",
                json={"eventId": f"t-mkt-{i}", "symbol": "AAPL", "price": p},
            )
            assert r_mkt.status_code == 200
        r_anom = client.get("/api/v1/ai/market/anomalies?symbol=AAPL")
        assert r_anom.status_code == 200
        assert len(r_anom.json()) >= 1

        r_sym = client.get("/api/v1/ai/market/anomalies/AAPL")
        assert r_sym.status_code == 200
        assert r_sym.json()["sampleCount"] == 7

        # Module B2 check (from mocked Portfolio Service)
        r_intel = client.get("/api/v1/ai/portfolio/intelligence/USR-API-1")
        assert r_intel.status_code == 200
        intel = r_intel.json()
        assert intel["dataSource"] == "PORTFOLIO_SERVICE"
        assert intel["totalPortfolioValue"] == 10000.0
        assert intel["cashBalance"] == 6000.0
        assert intel["topHoldingSymbol"] == "AAPL"
