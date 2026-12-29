"""Revalidate and replay corrected quarantine records into Snowflake."""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
from datetime import date, datetime
from decimal import Decimal, InvalidOperation, localcontext
from pathlib import Path
from typing import Any

import snowflake.connector

from src.common.local_credentials import load_local_dev_credentials
from src.common.snowflake_auth import resolve_snowflake_auth

LOGGER = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[2]

load_local_dev_credentials()

ENVIRONMENT_ROLES = {
    "C360_DEV": "C360_DEV_ROLE",
    "C360_TEST": "C360_TEST_ROLE",
    "C360_PROD": "C360_PROD_ROLE",
}

SOURCE_CONFIG = {
    "RAW_AD_SPEND": {
        "business_key": "spend_id",
        "staging_table": "STG_AD_SPEND",
    },
    "RAW_PAYMENTS": {
        "business_key": "payment_id",
        "staging_table": "STG_PAYMENTS",
    },
    "RAW_VENDOR_CATALOG": {
        "business_key": "product_id",
        "staging_table": "STG_VENDOR_CATALOG",
    },
    "RAW_CLICKSTREAM": {
        "business_key": "event_id",
        "staging_table": "STG_CLICKSTREAM",
    },
    "RAW_CDC_CUSTOMERS": {
        "business_key": "customer_id",
        "staging_table": "INT_CUSTOMER_CDC_HISTORY",
    },
    "RAW_CDC_ORDERS": {
        "business_key": "order_id",
        "staging_table": "INT_ORDER_CDC_HISTORY",
    },
    "RAW_CDC_ORDER_ITEMS": {
        "business_key": "order_item_id",
        "staging_table": "INT_ORDER_ITEM_CDC_HISTORY",
    },
    "RAW_FX_RATES": {
        "business_key": "fx_rate_key",
        "staging_table": "STG_FX_RATES",
    },
}

SUPPORTED_SOURCES = set(SOURCE_CONFIG)

ALLOWED_REPLAY_DATABASES = {
    "C360_DEV": "C360_DEV_ROLE",
    "C360_TEST": "C360_TEST_ROLE",
}


def get_connection():
    """Create and validate an environment-specific Snowflake connection."""

    database = os.environ["SNOWFLAKE_DATABASE"]
    role = os.environ["SNOWFLAKE_ROLE"]

    if database not in ENVIRONMENT_ROLES:
        raise ValueError(f"Unsupported database: {database}")

    expected_role = ENVIRONMENT_ROLES[database]

    if role != expected_role:
        raise PermissionError(f"Expected role {expected_role}, received {role}")

    connection = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        **resolve_snowflake_auth(os.environ),
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        role=role,
        database=database,
        schema="QUARANTINE",
    )

    try:
        with connection.cursor() as cursor:
            cursor.execute("USE SECONDARY ROLES NONE")

            cursor.execute("SELECT CURRENT_DATABASE(), CURRENT_ROLE()")

            current_database, current_role = cursor.fetchone()

            if current_database != database or current_role != expected_role:
                raise PermissionError("Snowflake session environment mismatch.")

        LOGGER.info(
            "Connected to database=%s using role=%s",
            database,
            role,
        )

        return connection

    except Exception:
        connection.close()
        raise


def get_correction(connection, correction_id: str) -> dict[str, Any]:
    """Retrieve a single correction using its unique identifier."""

    with connection.cursor(snowflake.connector.DictCursor) as cursor:
        cursor.execute(
            """
            SELECT
                CORRECTION_ID,
                QUARANTINE_ID,
                QUARANTINE_KEY,
                SOURCE_TABLE,
                SOURCE_RECORD_ID,
                SOURCE_BATCH_ID,
                ORIGINAL_PAYLOAD,
                CORRECTED_PAYLOAD,
                STATUS,
                REPLAY_ATTEMPTS
            FROM QUARANTINE.QUARANTINE_CORRECTIONS
            WHERE CORRECTION_ID = %s
            """,
            (correction_id,),
        )

        records = cursor.fetchall()

    if not records:
        raise ValueError("Correction not found.")

    if len(records) != 1:
        raise ValueError("Duplicate correction IDs detected.")

    correction = records[0]

    for field in ("ORIGINAL_PAYLOAD", "CORRECTED_PAYLOAD"):
        if isinstance(correction[field], str):
            correction[field] = json.loads(correction[field])

        if not isinstance(correction[field], dict):
            raise ValueError(f"Invalid payload: {field}")

    if correction["SOURCE_TABLE"] not in SUPPORTED_SOURCES:
        raise ValueError(f"Unsupported source: {correction['SOURCE_TABLE']}")

    return correction


def parse_number(value: Any) -> Decimal | None:
    """Safely convert a value into a finite decimal."""

    if value is None or isinstance(value, bool):
        return None

    try:
        number = Decimal(str(value))

        if not number.is_finite():
            return None

        return number

    except (InvalidOperation, ValueError, TypeError):
        return None


def fits_numeric_range(
    value: Decimal,
    precision: int,
    scale: int,
) -> bool:
    """Check whether a decimal fits a Snowflake NUMBER type."""

    with localcontext() as context:
        context.prec = max(50, precision + 5)

        limit = Decimal(10) ** (precision - scale)
        rounding_increment = Decimal(10) ** (-scale)

        return value.copy_abs() < limit - rounding_increment / 2


def validate_ad_spend(payload: dict[str, Any]) -> list[str]:
    """Validate corrected Ad Spend data before replay."""

    required_fields = {
        "spend_id": "MISSING_SPEND_ID",
        "campaign_id": "MISSING_CAMPAIGN_ID",
        "campaign_name": "MISSING_CAMPAIGN_NAME",
        "channel": "MISSING_CHANNEL",
    }

    for field, error in required_fields.items():
        value = payload.get(field)

        if not isinstance(value, str) or not value.strip():
            return [error]

        # Validate supported advertising channels.
    channel = payload["channel"].strip().lower()

    if channel not in {
        "google_ads",
        "facebook_ads",
        "instagram_ads",
        "youtube_ads",
    }:
        return ["INVALID_CHANNEL"]

    # Validate date format.
    spend_date = payload.get("spend_date")

    try:
        if not isinstance(spend_date, str):
            return ["INVALID_SPEND_DATE"]

        parsed_date = date.fromisoformat(spend_date)

        if parsed_date.isoformat() != spend_date:
            return ["INVALID_SPEND_DATE"]

    except (ValueError, TypeError):
        return ["INVALID_SPEND_DATE"]

    # Validate spend amount.
    amount = parse_number(payload.get("spend_amount"))

    if amount is None or amount < 0:
        return ["NEGATIVE_SPEND"]

    if not fits_numeric_range(amount, 18, 2):
        return ["SPEND_AMOUNT_OUT_OF_RANGE"]

    # Validate impressions and clicks.
    impressions = parse_number(payload.get("impressions"))
    clicks = parse_number(payload.get("clicks"))

    for value in (impressions, clicks):
        if (
            value is None
            or value < 0
            or value != value.to_integral_value()
            or not fits_numeric_range(value, 38, 12)
        ):
            return ["INVALID_CLICKS"]

    if clicks > impressions:
        return ["INVALID_CLICKS"]

    # Validate currency.
    currency = payload.get("currency")

    if not isinstance(currency, str) or currency.strip().upper() not in {
        "INR",
        "USD",
        "EUR",
        "GBP",
    }:
        return ["INVALID_CURRENCY"]

    # Validate conversions.
    conversions = parse_number(payload.get("conversions"))

    if (
        conversions is None
        or conversions < 0
        or conversions != conversions.to_integral_value()
        or not fits_numeric_range(conversions, 38, 12)
        or conversions > clicks
    ):
        return ["INVALID_CONVERSIONS"]

    return []


def normalize_payment_order_id(value: Any) -> int | None:
    """Normalize a positive payment order ID for reference validation."""

    if isinstance(value, bool):
        return None

    if not isinstance(value, (str, int)):
        return None

    normalized = str(value).strip()

    if not re.fullmatch(r"[0-9]+", normalized):
        return None

    digits = normalized.lstrip("0")

    if not digits or len(digits) > 38:
        return None

    return int(digits)


def validate_payment(payload: dict[str, Any]) -> list[str]:
    """Validate corrected Payment data before replay."""

    payment_id = payload.get("payment_id")

    if not isinstance(payment_id, str) or not payment_id.strip():
        return ["MISSING_PAYMENT_ID"]

    order_id = payload.get("order_id")

    if order_id is None or (isinstance(order_id, str) and not order_id.strip()):
        return ["MISSING_ORDER_ID"]

    if normalize_payment_order_id(order_id) is None:
        return ["INVALID_ORDER_ID"]

    # Validate payment amount.
    amount = parse_number(payload.get("amount"))

    if amount is None or amount <= 0:
        return ["INVALID_AMOUNT"]

    if not fits_numeric_range(amount, 38, 12):
        return ["INVALID_AMOUNT"]

    if not fits_numeric_range(amount, 18, 2):
        return ["AMOUNT_OUT_OF_RANGE"]

    if amount < Decimal("0.005"):
        return ["INVALID_AMOUNT"]

    # Validate payment status.
    payment_status = payload.get("payment_status")

    if not isinstance(payment_status, str) or payment_status.strip().upper() not in {
        "SUCCESS",
        "FAILED",
        "PENDING",
        "REFUNDED",
    }:
        return ["UNKNOWN_PAYMENT_STATUS"]

    # Validate customer ID.
    customer_id = parse_number(payload.get("customer_id"))

    if (
        customer_id is None
        or customer_id <= 0
        or customer_id != customer_id.to_integral_value()
        or not fits_numeric_range(customer_id, 38, 12)
    ):
        return ["INVALID_CUSTOMER_ID"]

    # Validate currency.
    currency = payload.get("currency")

    if not isinstance(currency, str) or currency.strip().upper() not in {
        "INR",
        "USD",
        "EUR",
        "GBP",
    }:
        return ["INVALID_CURRENCY"]

    # Validate payment method.
    payment_method = payload.get("payment_method")

    if not isinstance(payment_method, str) or not payment_method.strip():
        return ["MISSING_PAYMENT_METHOD"]

    # Validate transaction timestamp.
    transaction_timestamp = payload.get("transaction_timestamp")

    if not isinstance(transaction_timestamp, str):
        return ["INVALID_TRANSACTION_TIMESTAMP"]

    try:
        parsed_timestamp = datetime.fromisoformat(
            transaction_timestamp.strip().replace("Z", "+00:00")
        )

        if parsed_timestamp.utcoffset() is None:
            return ["INVALID_TRANSACTION_TIMESTAMP"]

    except (ValueError, TypeError, OverflowError):
        return ["INVALID_TRANSACTION_TIMESTAMP"]

    return []


def validate_vendor_catalog(
    payload: dict[str, Any],
) -> list[str]:
    """Validate corrected Vendor Catalog data before replay."""

    required_fields = {
        "product_id": "MISSING_PRODUCT_ID",
        "product_name": "MISSING_PRODUCT_NAME",
        "sku": "MISSING_SKU",
        "vendor_id": "MISSING_VENDOR_ID",
    }

    for field, error in required_fields.items():
        value = payload.get(field)

        if not isinstance(value, str) or not value.strip():
            return [error]

    # Validate list price.
    list_price = parse_number(payload.get("list_price"))

    if list_price is None or list_price <= 0:
        return ["INVALID_LIST_PRICE"]

    if not fits_numeric_range(list_price, 38, 12):
        return ["INVALID_LIST_PRICE"]

    if not fits_numeric_range(list_price, 18, 2):
        return ["LIST_PRICE_OUT_OF_RANGE"]

    if list_price < Decimal("0.005"):
        return ["INVALID_LIST_PRICE"]

    # Validate stock quantity.
    stock_quantity = parse_number(payload.get("stock_quantity"))

    if (
        stock_quantity is None
        or stock_quantity < 0
        or stock_quantity != stock_quantity.to_integral_value()
        or not fits_numeric_range(stock_quantity, 38, 12)
    ):
        return ["INVALID_STOCK_QUANTITY"]

    # Validate currency.
    currency = payload.get("currency")

    if not isinstance(currency, str) or currency.strip().upper() not in {
        "INR",
        "USD",
        "EUR",
        "GBP",
    }:
        return ["INVALID_CURRENCY"]

    # Validate brand.
    brand = payload.get("brand")

    if not isinstance(brand, str) or not brand.strip():
        return ["MISSING_BRAND"]

    # Validate category.
    category = payload.get("category")

    if not isinstance(category, str) or not category.strip():
        return ["MISSING_CATEGORY"]

    # Validate updated timestamp.
    updated_at = payload.get("updated_at")

    if not isinstance(updated_at, str):
        return ["INVALID_UPDATED_AT"]

    try:
        parsed_timestamp = datetime.fromisoformat(updated_at.strip().replace("Z", "+00:00"))

        if parsed_timestamp.utcoffset() is None:
            return ["INVALID_UPDATED_AT"]

    except (ValueError, TypeError, OverflowError):
        return ["INVALID_UPDATED_AT"]

    return []


def validate_clickstream(payload: dict) -> list[str]:
    """Validate a corrected clickstream payload."""

    event_id = payload.get("event_id")

    if not isinstance(event_id, str) or not event_id.strip():
        return ["MISSING_EVENT_ID"]

    session_id = payload.get("session_id")

    if not isinstance(session_id, str) or not session_id.strip():
        return ["MISSING_SESSION_ID"]

    event_type = payload.get("event_type")

    if not isinstance(event_type, str):
        return ["INVALID_EVENT_TYPE"]

    event_type = event_type.strip().lower()

    if event_type not in {
        "page_view",
        "product_view",
        "add_to_cart",
        "remove_from_cart",
        "checkout_started",
        "purchase",
    }:
        return ["INVALID_EVENT_TYPE"]

    event_timestamp = payload.get("event_timestamp")

    if not isinstance(event_timestamp, str):
        return ["INVALID_EVENT_TIMESTAMP"]

    try:
        parsed_timestamp = datetime.fromisoformat(event_timestamp.strip().replace("Z", "+00:00"))

        if parsed_timestamp.utcoffset() is None:
            return ["INVALID_EVENT_TIMESTAMP"]

    except (ValueError, TypeError, OverflowError):
        return ["INVALID_EVENT_TIMESTAMP"]

    customer_id = parse_number(payload.get("customer_id"))

    if (
        customer_id is None
        or customer_id <= 0
        or customer_id != customer_id.to_integral_value()
        or not fits_numeric_range(customer_id, 38, 12)
    ):
        return ["INVALID_CUSTOMER_ID"]

    device_type = payload.get("device_type")

    if not isinstance(device_type, str) or device_type.strip().lower() not in {
        "desktop",
        "mobile",
        "tablet",
    }:
        return ["INVALID_DEVICE_TYPE"]

    raw_product_id = payload.get("product_id")

    if isinstance(raw_product_id, str) and raw_product_id.strip() == "null":
        raw_product_id = None

    product_required = event_type in {
        "product_view",
        "add_to_cart",
        "remove_from_cart",
        "purchase",
    }

    if product_required and raw_product_id is None:
        return ["MISSING_PRODUCT_ID"]

    if raw_product_id is not None:
        product_id = parse_number(raw_product_id)

        if (
            product_id is None
            or product_id <= 0
            or product_id != product_id.to_integral_value()
            or not fits_numeric_range(product_id, 38, 12)
        ):
            return ["INVALID_PRODUCT_ID"]

    page_url = payload.get("page_url")

    if not isinstance(page_url, str) or not page_url.strip():
        return ["MISSING_PAGE_URL"]

    referrer = payload.get("referrer")

    if not isinstance(referrer, str) or referrer.strip().lower() not in {
        "direct",
        "google",
        "facebook",
        "email",
        "instagram",
    }:
        return ["INVALID_REFERRER"]

    return []


def get_customer_cdc_data(
    payload: dict[str, Any],
) -> tuple[str, dict[str, Any]]:
    """Extract the operation and relevant Debezium customer image."""

    envelope = payload.get("payload")

    if not isinstance(envelope, dict):
        raise ValueError("INVALID_CDC_OPERATION")

    operation = envelope.get("op")

    if operation not in ("c", "u", "r", "d"):
        raise ValueError("INVALID_CDC_OPERATION")

    image = "before" if operation == "d" else "after"

    customer_data = envelope.get(image)

    if not isinstance(customer_data, dict):
        raise ValueError("INVALID_CUSTOMER_ID")

    return operation, customer_data


def parse_customer_timestamp(value: Any) -> datetime | None:
    """Parse a timezone-aware customer timestamp."""

    if not isinstance(value, str):
        return None

    try:
        timestamp = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))

        if timestamp.utcoffset() is None:
            return None

        return timestamp

    except (ValueError, TypeError, OverflowError):
        return None


def validate_customer(
    payload: dict[str, Any],
) -> list[str]:
    """Validate corrected Customer CDC records."""

    try:
        operation, customer_data = get_customer_cdc_data(payload)

    except ValueError as error:
        return [str(error)]

    customer_id = parse_number(customer_data.get("customer_id"))

    if (
        customer_id is None
        or customer_id <= 0
        or customer_id != customer_id.to_integral_value()
        or not fits_numeric_range(customer_id, 38, 12)
    ):
        return ["INVALID_CUSTOMER_ID"]

    # Delete events require only a valid operation and ID.
    if operation == "d":
        return []

    first_name = customer_data.get("first_name")
    last_name = customer_data.get("last_name")

    if (
        not isinstance(first_name, str)
        or not first_name.strip()
        or not isinstance(last_name, str)
        or not last_name.strip()
    ):
        return ["MISSING_CUSTOMER_NAME"]

    email = customer_data.get("email")

    if not isinstance(email, str) or not email.strip() or "@" not in email:
        return ["INVALID_EMAIL"]

    created_at = parse_customer_timestamp(customer_data.get("created_at"))

    if created_at is None:
        return ["INVALID_CREATED_AT"]

    updated_at = parse_customer_timestamp(customer_data.get("updated_at"))

    if updated_at is None:
        return ["INVALID_UPDATED_AT"]

    if updated_at < created_at:
        return ["INVALID_TIMESTAMP_SEQUENCE"]

    return []


def get_order_cdc_data(
    payload: dict[str, Any],
) -> tuple[str, dict[str, Any]]:
    """Extract the relevant Debezium order image."""

    envelope = payload.get("payload")

    if not isinstance(envelope, dict):
        raise ValueError("INVALID_CDC_OPERATION")

    operation = envelope.get("op")

    if operation not in ("c", "u", "r", "d"):
        raise ValueError("INVALID_CDC_OPERATION")

    image = "before" if operation == "d" else "after"

    order_data = envelope.get(image)

    if not isinstance(order_data, dict):
        raise ValueError("INVALID_ORDER_ID")

    return operation, order_data


def get_order_item_cdc_data(
    payload: dict[str, Any],
) -> tuple[str, dict[str, Any]]:
    """Extract the relevant Order Items CDC record image."""

    envelope = payload.get("payload")

    if not isinstance(envelope, dict):
        raise ValueError("INVALID_CDC_OPERATION")

    operation = envelope.get("op")

    if operation not in ("c", "u", "r", "d"):
        raise ValueError("INVALID_CDC_OPERATION")

    image_key = "before" if operation == "d" else "after"

    order_item_data = envelope.get(image_key)

    if not isinstance(order_item_data, dict):
        raise ValueError("INVALID_ORDER_ITEM_ID")

    return operation, order_item_data


def validate_order_item(
    payload: dict[str, Any],
) -> list[str]:
    """Validate an Order Items CDC payload."""

    try:
        operation, item = get_order_item_cdc_data(payload)
    except ValueError as exc:
        return [str(exc)]

    order_item_id = parse_number(item.get("order_item_id"))

    if (
        order_item_id is None
        or order_item_id <= 0
        or order_item_id != order_item_id.to_integral_value()
        or not fits_numeric_range(order_item_id, 38, 12)
    ):
        return ["INVALID_ORDER_ITEM_ID"]

    if operation == "d":
        return []

    integer_fields = {
        "order_id": "INVALID_ORDER_ID",
        "product_id": "INVALID_PRODUCT_ID",
        "quantity": "INVALID_QUANTITY",
    }

    for field, rule in integer_fields.items():
        value = parse_number(item.get(field))

        if (
            value is None
            or value <= 0
            or value != value.to_integral_value()
            or not fits_numeric_range(value, 38, 12)
        ):
            return [rule]

    monetary_fields = {
        "unit_price": "INVALID_UNIT_PRICE",
        "discount_amount": "INVALID_DISCOUNT_AMOUNT",
        "tax_amount": "INVALID_TAX_AMOUNT",
        "shipping_amount": "INVALID_SHIPPING_AMOUNT",
        "line_total": "INVALID_LINE_TOTAL",
    }

    for field, rule in monetary_fields.items():
        value = parse_number(item.get(field))

        if value is None or value < 0 or not fits_numeric_range(value, 18, 2):
            return [rule]

    created_at = parse_customer_timestamp(item.get("created_at"))

    if created_at is None:
        return ["INVALID_CREATED_AT"]

    updated_at = parse_customer_timestamp(item.get("updated_at"))

    if updated_at is None:
        return ["INVALID_UPDATED_AT"]

    if updated_at < created_at:
        return ["INVALID_TIMESTAMP_SEQUENCE"]

    return []


def validate_order(
    payload: dict[str, Any],
) -> list[str]:
    """Validate corrected Orders CDC records."""

    try:
        operation, order_data = get_order_cdc_data(payload)

    except ValueError as error:
        return [str(error)]

    order_id = parse_number(order_data.get("order_id"))

    if (
        order_id is None
        or order_id <= 0
        or order_id != order_id.to_integral_value()
        or not fits_numeric_range(order_id, 38, 12)
    ):
        return ["INVALID_ORDER_ID"]

    if operation == "d":
        return []

    customer_id = parse_number(order_data.get("customer_id"))

    if (
        customer_id is None
        or customer_id <= 0
        or customer_id != customer_id.to_integral_value()
        or not fits_numeric_range(customer_id, 38, 12)
    ):
        return ["INVALID_CUSTOMER_ID"]

    order_status = order_data.get("order_status")

    if not isinstance(order_status, str) or not order_status.strip():
        return ["INVALID_ORDER_STATUS"]

    total_amount = parse_number(order_data.get("total_amount"))

    if total_amount is None or total_amount < 0 or not fits_numeric_range(total_amount, 18, 2):
        return ["INVALID_TOTAL_AMOUNT"]

    created_at = parse_customer_timestamp(order_data.get("created_at"))

    if created_at is None:
        return ["INVALID_CREATED_AT"]

    updated_at = parse_customer_timestamp(order_data.get("updated_at"))

    if updated_at is None:
        return ["INVALID_UPDATED_AT"]

    if updated_at < created_at:
        return ["INVALID_TIMESTAMP_SEQUENCE"]

    return []


def validate_fx_rate(
    payload: dict[str, Any],
) -> list[str]:
    """Validate a corrected FX Rates payload."""

    base_currency = payload.get("base_currency")
    quote_currency = payload.get("quote_currency")

    if not isinstance(base_currency, str) or not base_currency.strip():
        return ["MISSING_BASE_CURRENCY"]

    if not isinstance(quote_currency, str) or not quote_currency.strip():
        return ["MISSING_QUOTE_CURRENCY"]

    base_currency = base_currency.strip().upper()
    quote_currency = quote_currency.strip().upper()

    if len(base_currency) != 3 or len(quote_currency) != 3:
        return ["INVALID_CURRENCY_CODE_LENGTH"]

    if not re.fullmatch(r"[A-Z]{3}", base_currency) or not re.fullmatch(
        r"[A-Z]{3}", quote_currency
    ):
        return ["INVALID_CURRENCY_CODE"]

    if base_currency == quote_currency:
        return ["SAME_BASE_AND_QUOTE_CURRENCY"]

    exchange_rate = parse_number(payload.get("exchange_rate"))

    if (
        exchange_rate is None
        or exchange_rate < Decimal("0.000000005")
        or not fits_numeric_range(exchange_rate, 20, 8)
    ):
        return ["INVALID_EXCHANGE_RATE"]

    rate_date = payload.get("rate_date")

    try:
        if not isinstance(rate_date, str):
            return ["INVALID_RATE_DATE"]

        parsed_date = date.fromisoformat(rate_date)

        if parsed_date.isoformat() != rate_date:
            return ["INVALID_RATE_DATE"]

    except (ValueError, TypeError):
        return ["INVALID_RATE_DATE"]

    return []


def validate_payload(
    source_table: str,
    payload: dict[str, Any],
) -> list[str]:
    """Route corrected payloads to source-specific validators."""

    validators = {
        "RAW_AD_SPEND": validate_ad_spend,
        "RAW_PAYMENTS": validate_payment,
        "RAW_VENDOR_CATALOG": validate_vendor_catalog,
        "RAW_CLICKSTREAM": validate_clickstream,
        "RAW_CDC_CUSTOMERS": validate_customer,
        "RAW_CDC_ORDERS": validate_order,
        "RAW_CDC_ORDER_ITEMS": validate_order_item,
        "RAW_FX_RATES": validate_fx_rate,
    }

    if source_table not in validators:
        raise ValueError(f"Unsupported source: {source_table}")

    return validators[source_table](payload)


def validate_referential_integrity(
    connection,
    source_table: str,
    payload: dict,
) -> list[str]:
    """Validate referenced business keys before quarantine replay."""

    if source_table == "RAW_CDC_ORDERS":
        operation, order = get_order_cdc_data(payload)

        if operation == "d":
            return []

        customer_id = parse_number(order.get("customer_id"))

        if (
            customer_id is None
            or customer_id <= 0
            or customer_id != customer_id.to_integral_value()
            or not fits_numeric_range(customer_id, 38, 12)
        ):
            return ["INVALID_CUSTOMER_ID"]

        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT COUNT(*)
                FROM STAGING.INT_KNOWN_CUSTOMERS
                WHERE CUSTOMER_ID = %s
                """,
                (int(customer_id),),
            )

            count = cursor.fetchone()[0]

        if count == 0:
            return ["CUSTOMER_NOT_FOUND"]

    elif source_table == "RAW_CDC_ORDER_ITEMS":
        operation, item = get_order_item_cdc_data(payload)

        if operation == "d":
            return []

        order_id = parse_number(item.get("order_id"))

        if (
            order_id is None
            or order_id <= 0
            or order_id != order_id.to_integral_value()
            or not fits_numeric_range(order_id, 38, 12)
        ):
            return ["INVALID_ORDER_ID"]

        product_id = parse_number(item.get("product_id"))

        if (
            product_id is None
            or product_id <= 0
            or product_id != product_id.to_integral_value()
            or not fits_numeric_range(product_id, 38, 12)
        ):
            return ["INVALID_PRODUCT_ID"]

        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT COUNT(*)
                FROM STAGING.INT_KNOWN_ORDERS
                WHERE ORDER_ID = %s
                """,
                (int(order_id),),
            )

            count = cursor.fetchone()[0]

        if count == 0:
            return ["ORDER_NOT_FOUND"]

        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT COUNT(*)
                FROM STAGING.INT_KNOWN_PRODUCTS
                WHERE PRODUCT_ID = %s
                """,
                (int(product_id),),
            )

            count = cursor.fetchone()[0]

        if count == 0:
            return ["PRODUCT_NOT_FOUND"]

    elif source_table == "RAW_PAYMENTS":
        raw_order_id = payload.get("order_id")

        if raw_order_id is None or (isinstance(raw_order_id, str) and not raw_order_id.strip()):
            return ["MISSING_ORDER_ID"]

        order_id = normalize_payment_order_id(raw_order_id)

        if order_id is None:
            return ["INVALID_ORDER_ID"]

        customer_id = parse_number(payload.get("customer_id"))

        if (
            customer_id is None
            or customer_id <= 0
            or customer_id != customer_id.to_integral_value()
            or not fits_numeric_range(customer_id, 38, 12)
        ):
            return ["INVALID_CUSTOMER_ID"]

        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT COUNT(*)
                FROM STAGING.INT_KNOWN_ORDERS
                WHERE ORDER_ID = %s
                """,
                (order_id,),
            )

            count = cursor.fetchone()[0]

        if count == 0:
            return ["ORDER_NOT_FOUND"]

        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT COUNT(*)
                FROM STAGING.INT_KNOWN_ORDER_CUSTOMERS
                WHERE ORDER_ID = %s
                  AND CUSTOMER_ID = %s
                """,
                (order_id, int(customer_id)),
            )

            count = cursor.fetchone()[0]

        if count == 0:
            return ["CUSTOMER_MISMATCH"]

        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT COUNT(*)
                FROM STAGING.INT_KNOWN_CUSTOMERS
                WHERE CUSTOMER_ID = %s
                """,
                (int(customer_id),),
            )

            count = cursor.fetchone()[0]

        if count == 0:
            return ["CUSTOMER_NOT_FOUND"]

    return []


def generate_fx_rate_source_id(
    payload: dict[str, Any],
) -> str:
    """Generate the original FX Rates source record identity."""

    components = []

    for field in ("base_currency", "quote_currency", "rate_date"):
        if field not in payload:
            components.append("NULL")

        elif payload[field] is None:
            components.append("null")

        elif isinstance(payload[field], str):
            components.append(payload[field])

        else:
            components.append(
                json.dumps(
                    payload[field],
                    ensure_ascii=False,
                    separators=(",", ":"),
                    sort_keys=True,
                )
            )

    return "_".join(components)


def generate_fx_rate_business_key(
    payload: dict[str, Any],
) -> str:
    """Generate the normalized FX Rates business key."""

    base_currency = payload["base_currency"].strip().upper()
    quote_currency = payload["quote_currency"].strip().upper()
    rate_date = date.fromisoformat(payload["rate_date"])

    return f"{base_currency}|{quote_currency}|{rate_date.isoformat()}"


def validate_fx_rate_business_key(
    correction: dict[str, Any],
) -> None:
    """Protect FX Rates source identity and valid key components."""

    original = correction["ORIGINAL_PAYLOAD"]
    corrected = correction["CORRECTED_PAYLOAD"]

    source_record_id = correction["SOURCE_RECORD_ID"]
    source_batch_id = correction["SOURCE_BATCH_ID"]

    if (
        not isinstance(source_record_id, str)
        or not source_record_id.strip()
        or source_record_id != generate_fx_rate_source_id(original)
    ):
        raise ValueError("FX Rates original source identity mismatch.")

    if not isinstance(source_batch_id, str) or not source_batch_id.strip():
        raise ValueError("Invalid FX Rates source batch identity.")

    errors = validate_fx_rate(corrected)

    if errors:
        raise ValueError(f"Corrected FX Rates payload validation failed: {errors}")

    # Preserve valid currency components.
    for field in ("base_currency", "quote_currency"):
        original_value = original.get(field)

        if isinstance(original_value, str):
            normalized = original_value.strip().upper()

            if re.fullmatch(r"[A-Z]{3}", normalized):
                corrected_value = corrected[field].strip().upper()

                if normalized != corrected_value:
                    raise ValueError(f"FX Rates valid key component cannot be modified: {field}")

    # Preserve an already valid rate date.
    original_date = original.get("rate_date")

    if isinstance(original_date, str):
        try:
            parsed_date = date.fromisoformat(original_date)
        except ValueError:
            parsed_date = None

        if (
            parsed_date is not None
            and parsed_date.isoformat() == original_date
            and original_date != corrected["rate_date"]
        ):
            raise ValueError("FX Rates valid rate date cannot be modified.")


def validate_business_key(
    correction: dict[str, Any],
) -> None:
    """Ensure replay preserves the original business key."""

    source_table = correction["SOURCE_TABLE"]

    if source_table not in SOURCE_CONFIG:
        raise ValueError(f"Unsupported source: {source_table}")

    source_record_id = correction["SOURCE_RECORD_ID"]

    if source_table == "RAW_FX_RATES":
        validate_fx_rate_business_key(correction)
        return

    if source_table in (
        "RAW_CDC_CUSTOMERS",
        "RAW_CDC_ORDERS",
        "RAW_CDC_ORDER_ITEMS",
    ):
        original = correction["ORIGINAL_PAYLOAD"]
        corrected = correction["CORRECTED_PAYLOAD"]

        cdc_config = {
            "RAW_CDC_CUSTOMERS": (
                get_customer_cdc_data,
                "customer_id",
                "ecommerce.ecommerce.customers",
                "Customer",
            ),
            "RAW_CDC_ORDERS": (
                get_order_cdc_data,
                "order_id",
                "ecommerce.ecommerce.orders",
                "Order",
            ),
            "RAW_CDC_ORDER_ITEMS": (
                get_order_item_cdc_data,
                "order_item_id",
                "ecommerce.ecommerce.order_items",
                "Order Item",
            ),
        }

        extractor, business_key, topic, entity = cdc_config[source_table]

        original_operation, original_data = extractor(original)

        corrected_operation, corrected_data = extractor(corrected)

        original_id = parse_number(original_data.get(business_key))

        corrected_id = parse_number(corrected_data.get(business_key))

        recorded_id = parse_number(source_record_id)

        if (
            original_id is None
            or corrected_id is None
            or recorded_id is None
            or recorded_id <= 0
            or recorded_id != recorded_id.to_integral_value()
            or original_id != recorded_id
            or corrected_id != recorded_id
        ):
            raise ValueError("Corrected business key mismatch.")

        if original_operation != corrected_operation:
            raise ValueError("CDC operation cannot be modified.")

        original_envelope = original["payload"]
        corrected_envelope = corrected["payload"]

        image = "before" if original_operation == "d" else "after"

        original_metadata = {key: value for key, value in original_envelope.items() if key != image}

        corrected_metadata = {
            key: value for key, value in corrected_envelope.items() if key != image
        }

        if original_metadata != corrected_metadata:
            raise ValueError("CDC event metadata cannot be modified.")

        original_outer = {key: value for key, value in original.items() if key != "payload"}

        corrected_outer = {key: value for key, value in corrected.items() if key != "payload"}

        if original_outer != corrected_outer:
            raise ValueError("CDC envelope metadata cannot be modified.")

        source_batch_id = correction["SOURCE_BATCH_ID"]

        if not isinstance(source_batch_id, str) or not re.fullmatch(
            rf"{re.escape(topic)}-[0-9]+-[0-9]+",
            source_batch_id,
        ):
            raise ValueError(f"Invalid {entity} CDC event identity.")

        return

    # Existing validation for non-CDC sources.
    business_key = SOURCE_CONFIG[source_table]["business_key"]

    corrected_id = correction["CORRECTED_PAYLOAD"].get(business_key)

    if (
        not isinstance(source_record_id, str)
        or not source_record_id.strip()
        or not isinstance(corrected_id, str)
        or corrected_id != source_record_id
    ):
        raise ValueError("Corrected business key mismatch.")


def get_existing_replay(
    connection,
    correction_id: str,
) -> dict[str, Any] | None:
    """Check whether a correction has already been replayed."""

    with connection.cursor(snowflake.connector.DictCursor) as cursor:
        cursor.execute(
            """
            SELECT
                REPLAY_ID,
                CORRECTION_ID,
                QUARANTINE_KEY,
                SOURCE_TABLE,
                SOURCE_RECORD_ID,
                SOURCE_BATCH_ID,
                RAW_PAYLOAD,
                _BATCH_ID,
                _INGESTED_AT
            FROM BRONZE.REPLAYED_RECORDS
            WHERE CORRECTION_ID = %s
            """,
            (correction_id,),
        )

        records = cursor.fetchall()

    if len(records) > 1:
        raise ValueError(f"Duplicate replay records found: {correction_id}")

    if not records:
        return None

    replay = records[0]

    if isinstance(replay["RAW_PAYLOAD"], str):
        replay["RAW_PAYLOAD"] = json.loads(replay["RAW_PAYLOAD"])

    return replay


def verify_customer_replay_identity(
    connection,
    correction: dict[str, Any],
) -> None:
    """Prevent conflicting replays of the same Customer CDC event."""

    if correction["SOURCE_TABLE"] != "RAW_CDC_CUSTOMERS":
        return

    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT COUNT(*)
            FROM BRONZE.REPLAYED_RECORDS
            WHERE SOURCE_TABLE = 'RAW_CDC_CUSTOMERS'
              AND SOURCE_BATCH_ID = %s
              AND (
                  CORRECTION_ID IS NULL
                  OR CORRECTION_ID <> %s
              )
            """,
            (
                correction["SOURCE_BATCH_ID"],
                correction["CORRECTION_ID"],
            ),
        )

        count = cursor.fetchone()[0]

    if count != 0:
        raise ValueError("Conflicting Customer CDC Kafka identity detected.")


def verify_order_replay_identity(
    connection,
    correction: dict[str, Any],
) -> None:
    """Prevent conflicting replays of an Orders CDC event."""

    if correction["SOURCE_TABLE"] != "RAW_CDC_ORDERS":
        return

    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT COUNT(*)
            FROM BRONZE.REPLAYED_RECORDS
            WHERE SOURCE_TABLE = 'RAW_CDC_ORDERS'
              AND SOURCE_BATCH_ID = %s
              AND (
                  CORRECTION_ID IS NULL
                  OR CORRECTION_ID <> %s
              )
            """,
            (
                correction["SOURCE_BATCH_ID"],
                correction["CORRECTION_ID"],
            ),
        )

        count = cursor.fetchone()[0]

    if count != 0:
        raise ValueError("Conflicting Order CDC Kafka identity detected.")


def verify_order_item_replay_identity(
    connection,
    correction: dict[str, Any],
) -> None:
    """Prevent conflicting Order Items CDC replay identities."""

    if correction["SOURCE_TABLE"] != "RAW_CDC_ORDER_ITEMS":
        return

    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT COUNT(*)
            FROM BRONZE.REPLAYED_RECORDS
            WHERE SOURCE_TABLE = 'RAW_CDC_ORDER_ITEMS'
              AND SOURCE_BATCH_ID = %s
              AND (
                  CORRECTION_ID IS NULL
                  OR CORRECTION_ID <> %s
              )
            """,
            (
                correction["SOURCE_BATCH_ID"],
                correction["CORRECTION_ID"],
            ),
        )

        count = cursor.fetchone()[0]

        if count != 0:
            raise ValueError("Conflicting Order Items CDC Kafka identity detected.")


def verify_fx_rate_replay_identity(
    connection,
    correction: dict[str, Any],
) -> None:
    """Prevent conflicting replays of the same FX Rates record."""

    if correction["SOURCE_TABLE"] != "RAW_FX_RATES":
        return

    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT COUNT(*)
            FROM BRONZE.REPLAYED_RECORDS

            WHERE SOURCE_TABLE = 'RAW_FX_RATES'
              AND SOURCE_RECORD_ID = %s
              AND SOURCE_BATCH_ID = %s
              AND (
                  CORRECTION_ID IS NULL
                  OR CORRECTION_ID <> %s
              )
            """,
            (
                correction["SOURCE_RECORD_ID"],
                correction["SOURCE_BATCH_ID"],
                correction["CORRECTION_ID"],
            ),
        )

        count = cursor.fetchone()[0]

    if count != 0:
        raise ValueError("Conflicting FX Rates replay identity detected.")


def verify_fx_rate_business_key_collision(
    connection,
    correction: dict[str, Any],
) -> None:
    """Prevent corrected FX Rates from replacing unrelated valid records."""

    if correction["SOURCE_TABLE"] != "RAW_FX_RATES":
        return

    business_key = generate_fx_rate_business_key(correction["CORRECTED_PAYLOAD"])

    replay_batch_id = f"replay_{correction['CORRECTION_ID']}"

    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT COUNT(*)
            FROM STAGING.STG_FX_RATES

            WHERE FX_RATE_KEY = %s
              AND (
                  REPLAY_BATCH_ID IS NULL
                  OR REPLAY_BATCH_ID <> %s
              )
            """,
            (
                business_key,
                replay_batch_id,
            ),
        )

        count = cursor.fetchone()[0]

        if count != 0:
            raise ValueError("FX Rates business key collision detected.")

        cursor.execute(
            """
            SELECT COUNT(*)
            FROM BRONZE.REPLAYED_RECORDS

            WHERE SOURCE_TABLE = 'RAW_FX_RATES'

              AND CONCAT(
    UPPER(
        REGEXP_REPLACE(
            RAW_PAYLOAD:base_currency::STRING,
            '^[[:space:]]+|[[:space:]]+$',
            ''
        )
    ),
    '|',
    UPPER(
        REGEXP_REPLACE(
            RAW_PAYLOAD:quote_currency::STRING,
            '^[[:space:]]+|[[:space:]]+$',
            ''
        )
    ),
    '|',
    CASE
        WHEN TYPEOF(RAW_PAYLOAD:rate_date) = 'VARCHAR'
          AND REGEXP_LIKE(
              RAW_PAYLOAD:rate_date::STRING,
              '[0-9]{4}-[0-9]{2}-[0-9]{2}'
          )
          AND LEFT(
              RAW_PAYLOAD:rate_date::STRING,
              4
          ) <> '0000'
        THEN TO_VARCHAR(
            TRY_TO_DATE(
                RAW_PAYLOAD:rate_date::STRING,
                'YYYY-MM-DD'
            ),
            'YYYY-MM-DD'
        )
        ELSE NULL
    END
) = %s
              AND (
                  CORRECTION_ID IS NULL
                  OR CORRECTION_ID <> %s
              )
            """,
            (
                business_key,
                correction["CORRECTION_ID"],
            ),
        )

        count = cursor.fetchone()[0]

    if count != 0:
        raise ValueError("Conflicting FX Rates replay business key detected.")


def check_replay_state(
    connection,
    correction: dict[str, Any],
) -> str:
    """Determine whether a correction requires replay."""

    existing = get_existing_replay(
        connection,
        correction["CORRECTION_ID"],
    )

    status = correction["STATUS"]

    if existing is not None:
        identity_fields = (
            "CORRECTION_ID",
            "QUARANTINE_KEY",
            "SOURCE_TABLE",
            "SOURCE_RECORD_ID",
            "SOURCE_BATCH_ID",
        )

        for field in identity_fields:
            if existing[field] != correction[field]:
                raise ValueError(f"Replay identity mismatch: {field}")

        if existing["RAW_PAYLOAD"] != correction["CORRECTED_PAYLOAD"]:
            raise ValueError("Existing replay payload does not match correction.")

        if status == "RESOLVED":
            return "ALREADY_RESOLVED"

        if status == "CORRECTED":
            return "REQUIRES_RECONCILIATION"

        raise ValueError(f"Unexpected existing replay status: {status}")

    if status == "RESOLVED":
        raise ValueError("Resolved correction has no replay record.")

    if status == "CORRECTED":
        return "READY_FOR_REPLAY"

    raise ValueError(f"Correction is not eligible for replay: {status}")


def verify_original_record(
    connection,
    correction: dict[str, Any],
) -> None:
    """Verify that the correction matches an original Bronze record."""

    source_table = correction["SOURCE_TABLE"]

    if source_table not in SOURCE_CONFIG:
        raise ValueError(f"Unsupported source: {source_table}")

    business_key = SOURCE_CONFIG[source_table]["business_key"]

    if source_table == "RAW_FX_RATES":
        record_id_expression = """
            CONCAT(
                COALESCE(
                    b.RAW_PAYLOAD:base_currency::STRING,
                    'NULL'
                ),
                '_',
                COALESCE(
                    b.RAW_PAYLOAD:quote_currency::STRING,
                    'NULL'
                ),
                '_',
                COALESCE(
                    b.RAW_PAYLOAD:rate_date::STRING,
                    'NULL'
                )
            )
        """

    elif source_table in (
        "RAW_CDC_CUSTOMERS",
        "RAW_CDC_ORDERS",
        "RAW_CDC_ORDER_ITEMS",
    ):
        record_id_expression = f"""
            CASE
                WHEN b.RAW_PAYLOAD:payload:op::STRING = 'd'
                    THEN b.RAW_PAYLOAD:payload:before:{business_key}::STRING
                ELSE b.RAW_PAYLOAD:payload:after:{business_key}::STRING
            END
        """
    else:
        record_id_expression = f"b.RAW_PAYLOAD:{business_key}::STRING"

    with connection.cursor() as cursor:
        cursor.execute(
            f"""
            SELECT COUNT(*)
            FROM BRONZE.{source_table} b

            JOIN QUARANTINE.QUARANTINE_CORRECTIONS c
                ON b._BATCH_ID = c.SOURCE_BATCH_ID
                AND b.RAW_PAYLOAD = c.ORIGINAL_PAYLOAD
                AND {record_id_expression} =
                    c.SOURCE_RECORD_ID

            JOIN QUARANTINE.QUARANTINED_RECORDS q
                ON c.QUARANTINE_ID = q.QUARANTINE_ID
                AND c.QUARANTINE_KEY = q.QUARANTINE_KEY
                AND c.ORIGINAL_PAYLOAD = q.RAW_PAYLOAD
                AND c.SOURCE_BATCH_ID = q.SOURCE_BATCH_ID
                AND c.SOURCE_TABLE = q.SOURCE_TABLE
                AND c.SOURCE_RECORD_ID = q.SOURCE_RECORD_ID

            WHERE c.CORRECTION_ID = %s
              AND c.SOURCE_TABLE = %s
            """,
            (
                correction["CORRECTION_ID"],
                source_table,
            ),
        )

        count = cursor.fetchone()[0]

        if count != 1:
            raise ValueError(f"Expected one matching original record, found {count}")

        if source_table in (
            "RAW_CDC_CUSTOMERS",
            "RAW_CDC_ORDERS",
            "RAW_CDC_ORDER_ITEMS",
        ):
            cursor.execute(
                f"""
                SELECT COUNT(*)
                FROM BRONZE.{source_table}
                WHERE _BATCH_ID = %s
                """,
                (correction["SOURCE_BATCH_ID"],),
            )
        else:
            cursor.execute(
                f"""
                SELECT COUNT(*)
                FROM BRONZE.{source_table} b
                WHERE {record_id_expression} = %s
                  AND b._BATCH_ID = %s
                """,
                (
                    correction["SOURCE_RECORD_ID"],
                    correction["SOURCE_BATCH_ID"],
                ),
            )

        identity_count = cursor.fetchone()[0]

    if identity_count != 1:
        raise ValueError(f"Original record identity is not unique: {identity_count}")


def insert_replay(
    connection,
    correction: dict[str, Any],
) -> None:
    """Insert a validated correction into the replay table."""

    validate_business_key(correction)

    errors = validate_payload(
        correction["SOURCE_TABLE"],
        correction["CORRECTED_PAYLOAD"],
    )

    if errors:
        raise ValueError(f"Corrected payload validation failed: {errors}")

    reference_errors = validate_referential_integrity(
        connection,
        correction["SOURCE_TABLE"],
        correction["CORRECTED_PAYLOAD"],
    )

    if reference_errors:
        raise ValueError(f"Referential integrity validation failed: {reference_errors}")

    with connection.cursor() as cursor:
        cursor.execute(
            """
            MERGE INTO BRONZE.REPLAYED_RECORDS tgt

            USING (
                SELECT
                    c.CORRECTION_ID,
                    c.QUARANTINE_KEY,
                    c.SOURCE_TABLE,
                    c.SOURCE_RECORD_ID,
                    c.SOURCE_BATCH_ID,
                    c.CORRECTED_PAYLOAD
                FROM QUARANTINE.QUARANTINE_CORRECTIONS c
                JOIN QUARANTINE.QUARANTINED_RECORDS q
                    ON c.QUARANTINE_ID = q.QUARANTINE_ID
                    AND c.QUARANTINE_KEY = q.QUARANTINE_KEY
                WHERE c.CORRECTION_ID = %s
                  AND c.STATUS = 'CORRECTED'
                  AND q.STATUS = 'PENDING'
            ) src

            ON tgt.CORRECTION_ID = src.CORRECTION_ID

            WHEN NOT MATCHED THEN INSERT (
                CORRECTION_ID,
                QUARANTINE_KEY,
                SOURCE_TABLE,
                SOURCE_RECORD_ID,
                SOURCE_BATCH_ID,
                RAW_PAYLOAD,
                _INGESTED_AT,
                _SOURCE_SYSTEM,
                _BATCH_ID,
                REPLAYED_BY
            )

            VALUES (
                src.CORRECTION_ID,
                src.QUARANTINE_KEY,
                src.SOURCE_TABLE,
                src.SOURCE_RECORD_ID,
                src.SOURCE_BATCH_ID,
                src.CORRECTED_PAYLOAD,
                CURRENT_TIMESTAMP(),
                'quarantine_replay',
                'replay_' || src.CORRECTION_ID,
                CURRENT_USER()
            )
            """,
            (correction["CORRECTION_ID"],),
        )

        if cursor.rowcount != 1:
            raise RuntimeError("Expected exactly one replay record to be inserted.")


def verify_staging_record(
    connection,
    correction: dict[str, Any],
) -> None:
    """Verify that the corrected record is available in staging."""

    source_table = correction["SOURCE_TABLE"]

    if source_table not in SOURCE_CONFIG:
        raise ValueError(f"Unsupported source: {source_table}")

    config = SOURCE_CONFIG[source_table]

    staging_table = config["staging_table"]
    business_key = config["business_key"]

    replay_batch_id = f"replay_{correction['CORRECTION_ID']}"

    payload = correction["CORRECTED_PAYLOAD"]

    currency = None

    if source_table in {
        "RAW_PAYMENTS",
        "RAW_VENDOR_CATALOG",
        "RAW_AD_SPEND",
    }:
        currency = payload["currency"].strip().upper()

    with connection.cursor() as cursor:
        if source_table == "RAW_PAYMENTS":
            cursor.execute(
                f"""
                SELECT COUNT(*)
                FROM STAGING.{staging_table}

                WHERE {business_key} = %s
                  AND BATCH_ID = %s
                  AND SOURCE_SYSTEM = 'quarantine_replay'
                  AND CURRENCY = %s
                  AND ORDER_ID = %s
                  AND CUSTOMER_ID = %s
                  AND AMOUNT = TRY_TO_DECIMAL(%s, 18, 2)
                  AND PAYMENT_STATUS = %s
                  AND PAYMENT_METHOD = %s
                  AND TRANSACTION_TIMESTAMP =
                      TRY_TO_TIMESTAMP_TZ(%s)
                """,
                (
                    correction["SOURCE_RECORD_ID"].strip(),
                    replay_batch_id,
                    currency,
                    payload["order_id"].strip(),
                    int(Decimal(str(payload["customer_id"]))),
                    str(payload["amount"]),
                    payload["payment_status"].strip().upper(),
                    payload["payment_method"].strip().lower(),
                    payload["transaction_timestamp"].strip(),
                ),
            )
        elif source_table == "RAW_VENDOR_CATALOG":
            cursor.execute(
                f"""
                SELECT COUNT(*)
                FROM STAGING.{staging_table}

                WHERE {business_key} = %s
                  AND BATCH_ID = %s
                  AND REPLAY_BATCH_ID = %s
                  AND SOURCE_SYSTEM = 'quarantine_replay'
                  AND CURRENCY = %s
                  AND SKU = %s
                  AND PRODUCT_NAME = %s
                  AND VENDOR_ID = %s
                  AND BRAND = %s
                  AND CATEGORY = %s
                  AND LIST_PRICE =
                      TRY_TO_DECIMAL(%s, 18, 2)
                  AND STOCK_QUANTITY =
                      TRY_TO_DECIMAL(%s, 38, 0)
                  AND UPDATED_AT =
                      TRY_TO_TIMESTAMP_TZ(%s)
                """,
                (
                    correction["SOURCE_RECORD_ID"].strip(),
                    correction["SOURCE_BATCH_ID"],
                    replay_batch_id,
                    currency,
                    payload["sku"].strip(),
                    payload["product_name"].strip(),
                    payload["vendor_id"].strip(),
                    payload["brand"].strip(),
                    payload["category"].strip(),
                    str(payload["list_price"]),
                    str(payload["stock_quantity"]),
                    payload["updated_at"].strip(),
                ),
            )
        elif source_table == "RAW_CDC_CUSTOMERS":
            operation, customer_data = get_customer_cdc_data(payload)

            source_batch_id = correction["SOURCE_BATCH_ID"]

            topic, partition, offset = source_batch_id.rsplit("-", 2)

            cursor.execute(
                f"""
                SELECT COUNT(*)
                FROM STAGING.{staging_table}
                WHERE CUSTOMER_ID = %s
                  AND BATCH_ID = %s
                  AND CDC_EVENT_ID = %s
                  AND REPLAY_BATCH_ID = %s
                  AND IS_REPLAYED = TRUE
                  AND SOURCE_SYSTEM = 'quarantine_replay'
                  AND CDC_OPERATION = %s
                  AND IS_DELETED = %s
                  AND KAFKA_TOPIC = %s
                  AND KAFKA_PARTITION = %s
                  AND KAFKA_OFFSET = %s
                  AND EQUAL_NULL(FIRST_NAME, TRIM(%s))
                  AND EQUAL_NULL(LAST_NAME, TRIM(%s))
                  AND EQUAL_NULL(EMAIL, LOWER(TRIM(%s)))
                  AND EQUAL_NULL(CITY, TRIM(%s))
                  AND EQUAL_NULL(COUNTRY, TRIM(%s))
                  AND EQUAL_NULL(
                      CREATED_AT,
                      TRY_TO_TIMESTAMP_TZ(%s)
                  )
                  AND EQUAL_NULL(
                      UPDATED_AT,
                      TRY_TO_TIMESTAMP_TZ(%s)
                  )
                """,
                (
                    int(parse_number(customer_data["customer_id"])),
                    source_batch_id,
                    source_batch_id,
                    replay_batch_id,
                    operation,
                    operation == "d",
                    topic,
                    int(partition),
                    int(offset),
                    customer_data.get("first_name"),
                    customer_data.get("last_name"),
                    customer_data.get("email"),
                    customer_data.get("city"),
                    customer_data.get("country"),
                    customer_data.get("created_at"),
                    customer_data.get("updated_at"),
                ),
            )
        elif source_table == "RAW_CDC_ORDERS":
            operation, order_data = get_order_cdc_data(payload)

            source_batch_id = correction["SOURCE_BATCH_ID"]

            topic, partition, offset = source_batch_id.rsplit("-", 2)

            cursor.execute(
                f"""
                SELECT COUNT(*)
                FROM STAGING.{staging_table}
                WHERE ORDER_ID = %s
                  AND BATCH_ID = %s
                  AND CDC_EVENT_ID = %s
                  AND REPLAY_BATCH_ID = %s
                  AND IS_REPLAYED = TRUE
                  AND SOURCE_SYSTEM = 'quarantine_replay'
                  AND CDC_OPERATION = %s
                  AND IS_DELETED = %s
                  AND KAFKA_TOPIC = %s
                  AND KAFKA_PARTITION = %s
                  AND KAFKA_OFFSET = %s
                  AND EQUAL_NULL(
                           CUSTOMER_ID,
                           TRY_TO_DECIMAL(TO_VARCHAR(%s), 38, 12)
                        )
                  AND EQUAL_NULL(
                      ORDER_STATUS,
                      UPPER(TRIM(%s))
                  )
                  AND EQUAL_NULL(
                      TOTAL_AMOUNT,
                      TRY_TO_DECIMAL(TO_VARCHAR(%s), 18, 2)
                  )
                  AND EQUAL_NULL(
                      CREATED_AT,
                      TRY_TO_TIMESTAMP_TZ(%s)
                  )
                  AND EQUAL_NULL(
                      UPDATED_AT,
                      TRY_TO_TIMESTAMP_TZ(%s)
                  )
                """,
                (
                    int(parse_number(order_data["order_id"])),
                    source_batch_id,
                    source_batch_id,
                    replay_batch_id,
                    operation,
                    operation == "d",
                    topic,
                    int(partition),
                    int(offset),
                    order_data.get("customer_id"),
                    order_data.get("order_status"),
                    order_data.get("total_amount"),
                    order_data.get("created_at"),
                    order_data.get("updated_at"),
                ),
            )

        elif source_table == "RAW_CDC_ORDER_ITEMS":
            operation, item = get_order_item_cdc_data(payload)

            source_batch_id = correction["SOURCE_BATCH_ID"]

            topic, partition, offset = source_batch_id.rsplit("-", 2)

            cursor.execute(
                f"""
                SELECT COUNT(*)
                FROM STAGING.{staging_table}
                WHERE ORDER_ITEM_ID = %s
                  AND BATCH_ID = %s
                  AND CDC_EVENT_ID = %s
                  AND REPLAY_BATCH_ID = %s
                  AND IS_REPLAYED = TRUE
                  AND SOURCE_SYSTEM = 'quarantine_replay'
                  AND CDC_OPERATION = %s
                  AND IS_DELETED = %s
                  AND KAFKA_TOPIC = %s
                  AND KAFKA_PARTITION = %s
                  AND KAFKA_OFFSET = %s

                  AND EQUAL_NULL(
                      ORDER_ID,
                      TRY_TO_DECIMAL(TO_VARCHAR(%s), 38, 12)
                  )

                  AND EQUAL_NULL(
                      PRODUCT_ID,
                      TRY_TO_DECIMAL(TO_VARCHAR(%s), 38, 12)
                  )

                  AND EQUAL_NULL(
                      QUANTITY,
                      TRY_TO_DECIMAL(TO_VARCHAR(%s), 38, 12)
                  )

                  AND EQUAL_NULL(
                      UNIT_PRICE,
                      TRY_TO_DECIMAL(TO_VARCHAR(%s), 18, 2)
                  )

                  AND EQUAL_NULL(
                      DISCOUNT_AMOUNT,
                      TRY_TO_DECIMAL(TO_VARCHAR(%s), 18, 2)
                  )

                  AND EQUAL_NULL(
                      TAX_AMOUNT,
                      TRY_TO_DECIMAL(TO_VARCHAR(%s), 18, 2)
                  )

                  AND EQUAL_NULL(
                      SHIPPING_AMOUNT,
                      TRY_TO_DECIMAL(TO_VARCHAR(%s), 18, 2)
                  )

                  AND EQUAL_NULL(
                      LINE_TOTAL,
                      TRY_TO_DECIMAL(TO_VARCHAR(%s), 18, 2)
                  )

                  AND EQUAL_NULL(
                      CREATED_AT,
                      TRY_TO_TIMESTAMP_TZ(TO_VARCHAR(%s))
                  )

                  AND EQUAL_NULL(
                      UPDATED_AT,
                      TRY_TO_TIMESTAMP_TZ(TO_VARCHAR(%s))
                  )
                """,
                (
                    int(parse_number(item["order_item_id"])),
                    source_batch_id,
                    source_batch_id,
                    replay_batch_id,
                    operation,
                    operation == "d",
                    topic,
                    int(partition),
                    int(offset),
                    item.get("order_id"),
                    item.get("product_id"),
                    item.get("quantity"),
                    item.get("unit_price"),
                    item.get("discount_amount"),
                    item.get("tax_amount"),
                    item.get("shipping_amount"),
                    item.get("line_total"),
                    item.get("created_at"),
                    item.get("updated_at"),
                ),
            )

        elif source_table == "RAW_FX_RATES":
            fx_rate_key = generate_fx_rate_business_key(payload)

            cursor.execute(
                f"""
                SELECT COUNT(*)
                FROM STAGING.{staging_table}

                WHERE FX_RATE_KEY = %s
                  AND BATCH_ID = %s
                  AND REPLAY_BATCH_ID = %s
                  AND SOURCE_SYSTEM = 'quarantine_replay'

                  AND BASE_CURRENCY = %s
                  AND QUOTE_CURRENCY = %s

                  AND EXCHANGE_RATE =
                      TRY_TO_DECIMAL(
                          TO_VARCHAR(%s), 20, 8
                      )

                  AND RATE_DATE =
                      TRY_TO_DATE(
                          TO_VARCHAR(%s), 'YYYY-MM-DD'
                      )
                """,
                (
                    fx_rate_key,
                    correction["SOURCE_BATCH_ID"],
                    replay_batch_id,
                    payload["base_currency"].strip().upper(),
                    payload["quote_currency"].strip().upper(),
                    str(payload["exchange_rate"]),
                    payload["rate_date"],
                ),
            )

        elif source_table == "RAW_CLICKSTREAM":
            raw_product_id = payload.get("product_id")

            if isinstance(raw_product_id, str) and raw_product_id.strip() == "null":
                raw_product_id = None

            cursor.execute(
                f"""
                SELECT COUNT(*)
                FROM STAGING.{staging_table}
                WHERE {business_key} = %s
                    AND BATCH_ID = %s
                    AND SOURCE_SYSTEM = 'quarantine_replay'
                    AND SESSION_ID = %s
                    AND CUSTOMER_ID = %s
                    AND EQUAL_NULL(
                        PRODUCT_ID,
                        TRY_TO_DECIMAL(%s, 38, 0)
                    )
                    AND EVENT_TYPE = %s
                    AND EVENT_TIMESTAMP =
                        TRY_TO_TIMESTAMP_TZ(%s)
                    AND PAGE_URL = %s
                    AND DEVICE_TYPE = %s
                    AND REFERRER = %s
                """,
                (
                    correction["SOURCE_RECORD_ID"].strip(),
                    f"replay_{correction['CORRECTION_ID']}",
                    payload["session_id"].strip(),
                    int(parse_number(payload["customer_id"])),
                    (str(parse_number(raw_product_id)) if raw_product_id is not None else None),
                    payload["event_type"].strip().lower(),
                    payload["event_timestamp"].strip(),
                    payload["page_url"].strip(),
                    payload["device_type"].strip().lower(),
                    payload["referrer"].strip().lower(),
                ),
            )

        else:
            cursor.execute(
                f"""
                SELECT COUNT(*)
                FROM STAGING.{staging_table}

                WHERE {business_key} = %s
                  AND BATCH_ID = %s
                  AND SOURCE_SYSTEM = 'quarantine_replay'
                  AND CURRENCY = %s
                """,
                (
                    correction["SOURCE_RECORD_ID"].strip(),
                    replay_batch_id,
                    currency,
                ),
            )

        count = cursor.fetchone()[0]

    if count != 1:
        raise RuntimeError(f"Staging verification failed: found {count} records.")


def get_quarantine_status(
    connection,
    correction: dict[str, Any],
) -> str:
    """Retrieve the status of the original quarantined record."""

    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT STATUS
            FROM QUARANTINE.QUARANTINED_RECORDS
            WHERE QUARANTINE_ID = %s
              AND QUARANTINE_KEY = %s
            """,
            (
                correction["QUARANTINE_ID"],
                correction["QUARANTINE_KEY"],
            ),
        )

        records = cursor.fetchall()

    if len(records) != 1:
        raise ValueError("Expected exactly one quarantine record.")

    return records[0][0]


def resolve_correction(
    connection,
    correction: dict[str, Any],
) -> None:
    """Resolve quarantine and correction audit statuses."""

    with connection.cursor() as cursor:
        cursor.execute(
            """
            UPDATE QUARANTINE.QUARANTINED_RECORDS q
            SET
                STATUS = 'RESOLVED',
                RESOLVED_AT = CURRENT_TIMESTAMP(),
                REPROCESS_BATCH_ID = r._BATCH_ID
            FROM BRONZE.REPLAYED_RECORDS r
            WHERE q.QUARANTINE_ID = %s
              AND q.QUARANTINE_KEY = r.QUARANTINE_KEY
              AND r.CORRECTION_ID = %s
              AND q.STATUS = 'PENDING'
            """,
            (
                correction["QUARANTINE_ID"],
                correction["CORRECTION_ID"],
            ),
        )

        if cursor.rowcount != 1:
            raise RuntimeError("Quarantine status update failed.")

        cursor.execute(
            """
            UPDATE QUARANTINE.QUARANTINE_CORRECTIONS c
            SET
                STATUS = 'RESOLVED',
                REPLAY_ATTEMPTS = REPLAY_ATTEMPTS + 1,
                LAST_REPLAY_AT = r._INGESTED_AT,
                RESOLVED_AT = CURRENT_TIMESTAMP(),
                REPROCESS_BATCH_ID = r._BATCH_ID,
                ERROR_MESSAGE = NULL
            FROM BRONZE.REPLAYED_RECORDS r
            WHERE c.CORRECTION_ID = %s
              AND c.CORRECTION_ID = r.CORRECTION_ID
              AND c.QUARANTINE_KEY = r.QUARANTINE_KEY
              AND c.CORRECTED_PAYLOAD = r.RAW_PAYLOAD
              AND c.STATUS = 'CORRECTED'
            """,
            (correction["CORRECTION_ID"],),
        )

        if cursor.rowcount != 1:
            raise RuntimeError("Correction status update failed.")


def replay_correction(
    correction_id: str,
    dry_run: bool = True,
) -> str:
    """Revalidate and transactionally replay a correction."""

    if not dry_run:
        database = os.environ.get("SNOWFLAKE_DATABASE")
        role = os.environ.get("SNOWFLAKE_ROLE")

        if database not in ALLOWED_REPLAY_DATABASES:
            raise PermissionError("Confirmed replay is restricted to DEV and TEST.")

        expected_role = ALLOWED_REPLAY_DATABASES[database]

        if role != expected_role:
            raise PermissionError(
                f"Replay role mismatch: expected {expected_role}, received {role}."
            )

    connection = get_connection()

    try:
        connection.autocommit(False)

        with connection.cursor() as cursor:
            cursor.execute("BEGIN TRANSACTION")

        correction = get_correction(
            connection,
            correction_id,
        )

        verify_original_record(connection, correction)

        errors = validate_payload(
            correction["SOURCE_TABLE"],
            correction["CORRECTED_PAYLOAD"],
        )

        if errors:
            raise ValueError(f"Payload validation failed: {errors}")

        validate_business_key(correction)

        reference_errors = validate_referential_integrity(
            connection,
            correction["SOURCE_TABLE"],
            correction["CORRECTED_PAYLOAD"],
        )

        if reference_errors:
            raise ValueError(f"Referential integrity validation failed: {reference_errors}")

        verify_customer_replay_identity(
            connection,
            correction,
        )

        verify_order_replay_identity(
            connection,
            correction,
        )
        verify_order_item_replay_identity(connection, correction)

        verify_fx_rate_replay_identity(connection, correction)

        verify_fx_rate_business_key_collision(
            connection,
            correction,
        )

        state = check_replay_state(
            connection,
            correction,
        )

        quarantine_status = get_quarantine_status(
            connection,
            correction,
        )

        if state == "ALREADY_RESOLVED":
            if quarantine_status != "RESOLVED":
                raise RuntimeError("Inconsistent quarantine resolution status.")

            verify_staging_record(connection, correction)

            connection.rollback()

            LOGGER.info(
                "Correction already resolved: %s",
                correction_id,
            )

            return "ALREADY_RESOLVED"

        if quarantine_status != "PENDING":
            raise ValueError(f"Unexpected quarantine status: {quarantine_status}")

        if dry_run:
            connection.rollback()

            LOGGER.info(
                "Dry run completed: %s, state=%s",
                correction_id,
                state,
            )

            return f"DRY_RUN_{state}"

        if state == "READY_FOR_REPLAY":
            insert_replay(connection, correction)

        elif state != "REQUIRES_RECONCILIATION":
            raise RuntimeError(f"Unexpected replay state: {state}")

        verify_staging_record(connection, correction)

        resolve_correction(connection, correction)

        connection.commit()

        LOGGER.info(
            "Replay completed successfully: %s",
            correction_id,
        )

        return "RESOLVED"

    except Exception:
        connection.rollback()

        LOGGER.exception(
            "Replay failed for correction: %s",
            correction_id,
        )

        raise

    finally:
        connection.close()


def main() -> None:
    """Execute quarantine replay from the command line."""

    parser = argparse.ArgumentParser(
        description="Revalidate and replay corrected quarantine records."
    )

    parser.add_argument(
        "--correction-id",
        required=True,
        help="Unique correction identifier.",
    )

    parser.add_argument(
        "--confirm",
        action="store_true",
        help="Execute replay. Without this flag, run in dry-run mode.",
    )

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )

    if args.confirm:
        database = os.environ.get("SNOWFLAKE_DATABASE")
        role = os.environ.get("SNOWFLAKE_ROLE")

        if database not in ALLOWED_REPLAY_DATABASES:
            parser.error("Confirmed replay is restricted to DEV and TEST.")

        expected_role = ALLOWED_REPLAY_DATABASES[database]

        if role != expected_role:
            parser.error(f"Replay role mismatch: expected {expected_role}, received {role}.")

    result = replay_correction(
        correction_id=args.correction_id,
        dry_run=not args.confirm,
    )

    print(f"Replay result: {result}")


if __name__ == "__main__":
    main()
