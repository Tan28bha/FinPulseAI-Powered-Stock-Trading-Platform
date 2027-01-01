import json
import logging
import threading
import time
from datetime import datetime
from typing import Any, Dict, Optional

from confluent_kafka import Consumer, KafkaError, Producer

from config import Settings
from engine import RiskAssessmentEngine
from market_anomaly import MarketAnomalyDetector

logger = logging.getLogger("ai-service.kafka")


def _parse_event_ts(raw_ts: Any) -> Optional[float]:
    if raw_ts is None:
        return None
    if isinstance(raw_ts, (int, float)):
        return float(raw_ts)
    if isinstance(raw_ts, str):
        try:
            return datetime.fromisoformat(raw_ts.replace("Z", "+00:00")).timestamp()
        except ValueError:
            return None
    return None


class KafkaRiskWorker:
    """Consumes order-created and market price update events from Kafka and publishes
    risk assessment and market anomaly alert events.
    """

    def __init__(
        self,
        settings: Settings,
        engine: RiskAssessmentEngine,
        market_detector: Optional[MarketAnomalyDetector] = None,
    ):
        self.settings = settings
        self.engine = engine
        self.market_detector = market_detector
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._producer: Optional[Producer] = None
        self._consumer: Optional[Consumer] = None
        self.connected = False
        self.last_error: Optional[str] = None
        self.processed_count = 0
        self.duplicate_count = 0
        self.market_ticks_processed = 0
        self.market_alerts_emitted = 0
        self.market_duplicates_skipped = 0

    def _ensure_producer(self) -> Optional[Producer]:
        if self._producer is None:
            try:
                self._producer = Producer({"bootstrap.servers": self.settings.kafka_bootstrap_servers})
            except Exception as exc:
                self.last_error = str(exc)
                return None
        return self._producer

    def publish_assessment(self, assessment: Dict[str, Any]) -> bool:
        if not self.settings.kafka_enabled or assessment.get("duplicate"):
            return False
        producer = self._ensure_producer()
        if producer is None:
            return False
        try:
            payload = RiskAssessmentEngine.to_kafka_event(assessment)
            producer.produce(
                topic=self.settings.kafka_risk_assessed_topic,
                key=str(assessment["orderId"]).encode("utf-8"),
                value=json.dumps(payload).encode("utf-8"),
            )
            producer.poll(0)
            return True
        except Exception as exc:
            self.last_error = str(exc)
            logger.warning("Failed to publish risk assessment to Kafka: %s", exc)
            return False

    def publish_market_alert(self, alert: Dict[str, Any]) -> bool:
        if not self.settings.kafka_enabled:
            return False
        producer = self._ensure_producer()
        if producer is None:
            return False
        try:
            producer.produce(
                topic=self.settings.kafka_market_anomaly_topic,
                key=str(alert["symbol"]).encode("utf-8"),
                value=json.dumps(alert).encode("utf-8"),
            )
            producer.poll(0)
            return True
        except Exception as exc:
            self.last_error = str(exc)
            logger.warning("Failed to publish market anomaly alert to Kafka: %s", exc)
            return False

    def handle_raw_message(self, payload: Dict[str, Any], source: str = "KAFKA") -> Optional[Dict[str, Any]]:
        order_id = str(payload.get("orderId") or payload.get("id") or "").strip()
        user_id = str(payload.get("userId") or "").strip()
        symbol = str(payload.get("symbol") or "").strip().upper()
        order_type = str(payload.get("type") or payload.get("orderType") or "BUY").strip().upper()

        if not order_id or not user_id or not symbol:
            logger.warning("Skipping incomplete order-created event: %s", payload)
            return None

        quantity = int(payload.get("quantity") or 1)
        price = float(payload.get("price") or 0.0)
        event_id = str(payload.get("eventId") or f"kafka:{order_id}")
        event_ts = _parse_event_ts(payload.get("createdAt") or payload.get("timestamp"))
        ref_price = payload.get("referencePrice") or payload.get("marketOpen")
        avg_vol = payload.get("avgMarketVolume")

        assessment = self.engine.assess_transaction(
            order_id=order_id,
            user_id=user_id,
            symbol=symbol,
            order_type=order_type,
            quantity=quantity,
            price=price,
            event_id=event_id,
            event_timestamp=event_ts,
            reference_price=float(ref_price) if ref_price is not None else None,
            avg_market_volume=float(avg_vol) if avg_vol is not None else None,
            source=source,
            persist=True,
        )

        if assessment.get("duplicate"):
            self.duplicate_count += 1
            logger.info("Duplicate order-created event ignored (eventId=%s, orderId=%s)", event_id, order_id)
            return assessment

        self.processed_count += 1
        self.publish_assessment(assessment)
        return assessment

    def handle_market_message(self, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        if self.market_detector is None:
            return None

        symbol = str(payload.get("symbol") or "").strip().upper()
        raw_price = payload.get("price")
        if not symbol or raw_price is None:
            logger.warning("Skipping incomplete market price event: %s", payload)
            return None

        price = float(raw_price)
        raw_vol = payload.get("volume")
        volume = float(raw_vol) if raw_vol is not None else None
        raw_ts = payload.get("timestamp")
        event_ts = _parse_event_ts(raw_ts)
        ts_iso = raw_ts if isinstance(raw_ts, str) else None
        event_id = payload.get("eventId")

        result = self.market_detector.process_price_event(
            symbol=symbol,
            price=price,
            volume=volume,
            open_price=float(payload["open"]) if payload.get("open") is not None else None,
            high_price=float(payload["high"]) if payload.get("high") is not None else None,
            low_price=float(payload["low"]) if payload.get("low") is not None else None,
            event_id=str(event_id) if event_id else None,
            timestamp_iso=ts_iso,
            event_ts=event_ts,
        )

        if result.get("duplicate"):
            self.market_duplicates_skipped += 1
            return result

        self.market_ticks_processed += 1
        for alert in result.get("alerts", []):
            self.market_alerts_emitted += 1
            self.publish_market_alert(alert)
        return result

    def _run_loop(self) -> None:
        topics = list(dict.fromkeys(self.settings.kafka_order_created_topics + self.settings.kafka_market_price_topics))
        market_topics = set(self.settings.kafka_market_price_topics)

        while not self._stop_event.is_set():
            try:
                consumer = Consumer(
                    {
                        "bootstrap.servers": self.settings.kafka_bootstrap_servers,
                        "group.id": self.settings.kafka_consumer_group,
                        "auto.offset.reset": "earliest",
                        "enable.auto.commit": True,
                    }
                )
                consumer.subscribe(topics)
                self._consumer = consumer
                self.connected = True
                self.last_error = None
                logger.info(
                    "Kafka consumer subscribed to %s on %s",
                    topics,
                    self.settings.kafka_bootstrap_servers,
                )

                while not self._stop_event.is_set():
                    msg = consumer.poll(1.0)
                    if msg is None:
                        continue
                    if msg.error():
                        if msg.error().code() == KafkaError._PARTITION_EOF:
                            continue
                        if msg.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                            time.sleep(1.5)
                            continue
                        self.last_error = str(msg.error())
                        logger.warning("Kafka consumer error: %s", msg.error())
                        continue

                    try:
                        raw = msg.value().decode("utf-8")
                        payload = json.loads(raw)
                        if not isinstance(payload, dict):
                            continue
                        if msg.topic() in market_topics:
                            self.handle_market_message(payload)
                        else:
                            self.handle_raw_message(payload, source="KAFKA")
                    except Exception as exc:
                        logger.exception("Failed processing Kafka message on %s: %s", msg.topic(), exc)
            except Exception as exc:
                self.connected = False
                self.last_error = str(exc)
                logger.warning("Kafka worker reconnecting in 5s: %s", exc)
                self._stop_event.wait(5.0)
            finally:
                if self._consumer is not None:
                    try:
                        self._consumer.close()
                    except Exception:
                        pass
                    self._consumer = None
                self.connected = False

    def start(self) -> None:
        if not self.settings.kafka_enabled:
            logger.info("Kafka worker disabled via AI_KAFKA_ENABLED=false")
            return
        if self._thread and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._run_loop, name="kafka-risk-worker", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=3.0)
        if self._producer is not None:
            try:
                self._producer.flush(2.0)
            except Exception:
                pass
