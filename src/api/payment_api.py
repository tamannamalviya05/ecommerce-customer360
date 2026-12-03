"""Mock payment API using shared MySQL reference data."""

import random
from datetime import datetime, timedelta, timezone

from fastapi import FastAPI, HTTPException, Query

from src.common.reference_data import load_reference_data

app = FastAPI(
    title="E-commerce Payment API",
    description="Mock payment transaction API for the Customer 360 pipeline",
    version="1.0.0",
)


def generate_payments(
    count: int = 5000,
    seed: int = 42,
    base_time: datetime | None = None,
    orders: list[dict] | None = None,
) -> list[dict]:
    """Generate payments using valid order and customer relationships."""
    if count < 1:
        raise ValueError("count must be at least 1")

    if orders is None:
        orders = load_reference_data("orders")

    if not orders:
        raise ValueError("Order reference data cannot be empty")

    rng = random.Random(seed)
    payments = []

    payment_methods = [
        "credit_card",
        "debit_card",
        "upi",
        "net_banking",
        "wallet",
    ]

    payment_statuses = [
        "SUCCESS",
        "FAILED",
        "PENDING",
        "REFUNDED",
    ]

    base_time = base_time or datetime.now(timezone.utc)

    if base_time.tzinfo is None:
        base_time = base_time.replace(tzinfo=timezone.utc)

    for i in range(1, count + 1):
        order = rng.choice(orders)

        order_time = datetime.fromisoformat(order["created_at"])

        if order_time.tzinfo is None:
            order_time = order_time.replace(tzinfo=timezone.utc)

        if order_time > base_time:
            raise ValueError("Order creation time is after base_time")

        available_minutes = int((base_time - order_time).total_seconds() // 60)

        transaction_time = order_time + timedelta(
            minutes=rng.randint(0, min(1440, available_minutes))
        )

        payment = {
            "payment_id": f"PAY{i:06d}",
            "order_id": str(order["order_id"]),
            "customer_id": int(order["customer_id"]),
            "payment_method": rng.choice(payment_methods),
            "payment_status": rng.choice(payment_statuses),
            "amount": round(float(order["total_amount"]), 2),
            "currency": "INR",
            "transaction_timestamp": transaction_time.isoformat(),
        }

        # Inject invalid records at a reproducible 2% rate.
        if i % 50 == 0:
            defect = rng.choice(["missing_order", "negative_amount", "invalid_status"])

            if defect == "missing_order":
                payment.pop("order_id")
            elif defect == "negative_amount":
                payment["amount"] = -abs(payment["amount"])
            else:
                payment["payment_status"] = "UNKNOWN"

        payments.append(payment)

    return payments


PAYMENTS = None


def get_payment_data():
    """Load payment data only when required."""
    global PAYMENTS

    if PAYMENTS is None:
        PAYMENTS = generate_payments()

    return PAYMENTS


@app.get("/health")
def health_check():
    return {"status": "healthy", "service": "payment-api"}


@app.get("/payments")
def get_payments(
    limit: int = Query(default=100, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
):
    """Return paginated payment transactions."""
    payments = get_payment_data()

    return {
        "data": payments[offset : offset + limit],
        "limit": limit,
        "offset": offset,
        "total": len(payments),
    }


@app.get("/payments/{payment_id}")
def get_payment(payment_id: str):
    """Return one payment by its identifier."""
    for payment in get_payment_data():
        if payment["payment_id"] == payment_id:
            return payment

    raise HTTPException(status_code=404, detail="Payment not found")
