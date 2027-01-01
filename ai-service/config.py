import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import List


BASE_DIR = Path(__file__).resolve().parent


@dataclass
class Settings:
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    kafka_consumer_group: str = os.getenv("KAFKA_CONSUMER_GROUP", "ai-risk-service-group")
    kafka_order_created_topics: List[str] = field(
        default_factory=lambda: [
            t.strip()
            for t in os.getenv("KAFKA_ORDER_CREATED_TOPICS", "order.created,order-created").split(",")
            if t.strip()
        ]
    )
    kafka_risk_assessed_topic: str = os.getenv("KAFKA_RISK_ASSESSED_TOPIC", "order.risk.assessed")

    # Module B: Market Anomaly Kafka topics
    kafka_market_price_topics: List[str] = field(
        default_factory=lambda: [
            t.strip()
            for t in os.getenv(
                "KAFKA_MARKET_PRICE_TOPICS", "stock.price.updated,market.price.updated"
            ).split(",")
            if t.strip()
        ]
    )
    kafka_market_anomaly_topic: str = os.getenv(
        "KAFKA_MARKET_ANOMALY_TOPIC", "market.anomaly.detected"
    )
    kafka_enabled: bool = os.getenv("AI_KAFKA_ENABLED", "true").lower() == "true"

    # Upstream Java microservices (for Module B2 portfolio intelligence)
    portfolio_service_url: str = os.getenv("PORTFOLIO_SERVICE_URL", "http://localhost:8084")
    user_service_url: str = os.getenv("USER_SERVICE_URL", "http://localhost:8081")
    market_service_url: str = os.getenv("MARKET_SERVICE_URL", "http://localhost:8082")

    db_path: str = os.getenv("AI_DB_PATH", str(BASE_DIR / "data" / "ai_risk.db"))
    model_path: str = os.getenv("AI_MODEL_PATH", str(BASE_DIR / "artifacts" / "isolation_forest.joblib"))

    # Module A: Configurable combination weights (normalized in engine)
    rule_weight: float = float(os.getenv("AI_RULE_WEIGHT", "0.55"))
    ml_weight: float = float(os.getenv("AI_ML_WEIGHT", "0.45"))

    # Risk level thresholds on 0.0 - 1.0 scale
    medium_risk_threshold: float = float(os.getenv("AI_MEDIUM_THRESHOLD", "0.40"))
    high_risk_threshold: float = float(os.getenv("AI_HIGH_THRESHOLD", "0.75"))

    # Module A Rule thresholds
    max_normal_order_value: float = float(os.getenv("AI_MAX_NORMAL_ORDER_VALUE", "25000.0"))
    extreme_order_value: float = float(os.getenv("AI_EXTREME_ORDER_VALUE", "75000.0"))
    max_normal_quantity: int = int(os.getenv("AI_MAX_NORMAL_QTY", "100"))
    extreme_quantity: int = int(os.getenv("AI_EXTREME_QTY", "300"))
    freq_1m_threshold: int = int(os.getenv("AI_FREQ_1M_THRESHOLD", "4"))
    freq_5m_threshold: int = int(os.getenv("AI_FREQ_5M_THRESHOLD", "10"))
    freq_1h_threshold: int = int(os.getenv("AI_FREQ_1H_THRESHOLD", "25"))
    value_deviation_ratio_threshold: float = float(os.getenv("AI_VALUE_DEV_RATIO", "3.0"))
    price_deviation_pct_threshold: float = float(os.getenv("AI_PRICE_DEV_PCT", "5.0"))
    volume_anomaly_ratio_threshold: float = float(os.getenv("AI_VOLUME_ANOMALY_RATIO", "3.5"))

    # Module B1 Market anomaly thresholds
    market_min_baseline_ticks: int = int(os.getenv("AI_MARKET_MIN_TICKS", "6"))
    market_price_zscore_threshold: float = float(os.getenv("AI_MARKET_PRICE_Z", "2.5"))
    market_jump_pct_threshold: float = float(os.getenv("AI_MARKET_JUMP_PCT", "2.5"))
    market_volume_zscore_threshold: float = float(os.getenv("AI_MARKET_VOL_Z", "2.5"))
    market_volatility_ratio_threshold: float = float(os.getenv("AI_MARKET_VOLATILITY_RATIO", "2.2"))


settings = Settings()
