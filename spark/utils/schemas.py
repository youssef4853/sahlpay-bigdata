"""Explicit schemas (no schema inference anywhere in the project)."""
from pyspark.sql.types import (DoubleType, StringType, StructField, StructType, TimestampType)

# Format used by the producer: 2026-11-15T12:34:56Z
TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss'Z'"

TRANSACTION_SCHEMA = StructType([
    StructField("tx_id", StringType(), True),
    StructField("type", StringType(), True),            # P2M | P2P
    StructField("payer_wallet", StringType(), True),
    StructField("payee_id", StringType(), True),        # M-xxx (P2M) or W-xxxxx (P2P)
    StructField("device_id", StringType(), True),
    StructField("city", StringType(), True),
    StructField("channel", StringType(), True),         # APP | QR | USSD
    StructField("status", StringType(), True),
    StructField("amount_mad", DoubleType(), True),
    StructField("event_time", TimestampType(), True),
])

MERCHANT_SCHEMA = StructType([
    StructField("merchant_id", StringType(), False),
    StructField("name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("category", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
])

VALID_STATUSES = ["INITIATED", "AUTHORIZED", "COMPLETED", "REJECTED", "REVERSED"]
VALID_TYPES = ["P2M", "P2P"]
VALID_CHANNELS = ["APP", "QR", "USSD"]

JSON_READ_OPTIONS = {"timestampFormat": TS_FORMAT, "mode": "PERMISSIVE"}
