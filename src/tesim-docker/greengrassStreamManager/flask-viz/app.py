"""
Copyright 2020 Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0
"""
import logging
import json
import math
import time
from flask import Flask, Response, render_template
from stream_manager import (
    ExportDefinition,
    MessageStreamDefinition,
    ReadMessagesOptions,
    ResourceNotFoundException,
    S3ExportTaskDefinition,
    S3ExportTaskExecutorConfig,
    Status,
    StatusConfig,
    StatusLevel,
    StatusMessage,
    StrategyOnFull,
    StreamManagerClient,
    StreamManagerException,
)
from stream_manager.util import Util

app = Flask(__name__)

counter = 0

client = StreamManagerClient()

ANOMALY_SCORE_KEYS = (
    "anomaly_score_stream6",
    "anomaly_score_stream9",
    "anomaly_score_stream_11",
)

SENTINEL_VALUES = {"NA", "N/A", "null", "NULL", "", "-1.0", "-1", "NaN", "nan"}


def safe_parse_anomaly_score(value, default=None):
    """Safely parse an anomaly score value.

    Returns a numeric float if score is available and valid.
    Returns the ``default`` (default: None) when the score is unavailable
    due to cold-start, model error, or invalid input.
    """
    if value is None:
        return default
    if isinstance(value, (int, float)):
        if isinstance(value, float) and math.isnan(value):
            return default
        if value < 0:
            return default
        return float(value)
    if isinstance(value, str):
        stripped = value.strip()
        if stripped.upper() in {s.upper() for s in SENTINEL_VALUES}:
            return default
        try:
            parsed = float(stripped)
            if math.isnan(parsed) or parsed < 0:
                return default
            return parsed
        except (TypeError, ValueError):
            return default
    return default


def normalize_record(record):
    """Normalize a single JSON record from the RCF pipeline.

    * Replaces legacy "NA" strings and sentinel -1.0 values with ``None``
      for every ``anomaly_score_*`` field.
    * Ensures ``*_available`` boolean exists.
    * Preserves ``*_status`` / ``*_status_desc`` fields if emitted by
      the new protocol, otherwise back-fills from value inspection.
    """
    if not isinstance(record, dict):
        return record

    for key in ANOMALY_SCORE_KEYS:
        raw = record.get(key)
        parsed = safe_parse_anomaly_score(raw)
        record[key] = parsed
        available_key = key + "_available"
        status_key = key + "_status"
        desc_key = key + "_status_desc"
        str_key = key + "_str"

        if str_key not in record and isinstance(raw, str):
            record[str_key] = raw

        if available_key not in record:
            record[available_key] = parsed is not None

        if status_key not in record:
            record[status_key] = "VALID" if parsed is not None else "COLD_START_WARMING"

        if desc_key not in record:
            record[desc_key] = (
                "Score is computed and valid"
                if parsed is not None
                else "RCF model is warming up or score unavailable"
            )
    return record


def parse_message_payload(payload_bytes):
    try:
        decoded = payload_bytes.decode() if isinstance(payload_bytes, (bytes, bytearray)) else str(payload_bytes)
        return json.loads(decoded)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None


def fetch():
    response = []
    normalized_records = []
    try:
        stream_description = client.describe_message_stream(stream_name="GGTargetStream")
        message_list = client.read_messages(
            stream_name="GGTargetStream",
            options=ReadMessagesOptions(
                desired_start_sequence_number=stream_description.storage_status.newest_sequence_number-10,
                min_message_count=5,
                max_message_count=5,
                read_timeout_millis=3000
            )
        )
        for message in message_list:
            parsed = parse_message_payload(message.payload)
            if parsed is None:
                continue
            response.append(message.payload.decode())
            normalized_records.append(normalize_record(parsed))
    except StreamManagerException:
        logging.exception("StreamManagerException")
    except ConnectionError:
        logging.exception("ConnectionError")
    except Exception:
        logging.exception("Unexpected error while fetching stream data")

    if normalized_records:
        try:
            return json.dumps(normalized_records)
        except (TypeError, ValueError):
            pass
    return str(response).replace("'", "\"")


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/ts")
def timeseries():
    return render_template("ts.html")


@app.route('/data')
def dump():
    return Response(fetch(), mimetype='application/json')


@app.route('/tesim')
def stream():
    with open("../tesim.log", "r") as f:
        content = f.read()
    return app.response_class(content, mimetype='text/plain')
