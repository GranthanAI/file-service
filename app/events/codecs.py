"""Kafka compression codecs: other services (billing, auth, ...) may publish lz4 / snappy / zstd batches. aiokafka needs
the `cramjam` package for those; without it a consumer that meets such a batch raises on every poll and never advances.
Checked once at startup so that failure shows up at deploy time, not as a stuck consumer later."""

from app.core.logging import get_logger

logger = get_logger(__name__)


def missing_codecs() -> list[str]:
    import aiokafka.codec as codec

    checks = {"gzip": codec.has_gzip, "lz4": codec.has_lz4, "snappy": codec.has_snappy, "zstd": codec.has_zstd}
    return [name for name, available in checks.items() if not available()]


def check_kafka_codecs() -> None:
    """Raises RuntimeError naming the missing codecs (fail fast)."""
    missing = missing_codecs()
    if missing:
        logger.error("kafka_codec_missing", codecs=missing)
        raise RuntimeError(f"Kafka codecs not available: {', '.join(missing)} (install cramjam)")
    logger.info("kafka_codecs_ok")
