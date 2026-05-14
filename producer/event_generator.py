"""
Simulates NYC Taxi trip events at configurable throughput.

Produces realistic events based on time-of-day patterns:
  - Peak hours (7-9, 17-20): ~200 events/sec
  - Off-peak:                 ~40 events/sec
  - Late night (1-5):        ~10 events/sec
"""
import random
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone

# Zone IDs from NYC TLC taxonomy (1–263)
PICKUP_ZONES  = [161, 162, 163, 237, 236, 142, 141, 48, 79, 107, 264, 90, 68, 170, 186]
DROPOFF_ZONES = PICKUP_ZONES + [132, 138, 1, 2, 3, 4, 5]

VENDOR_IDS    = [1, 2]
PAYMENT_TYPES = [1, 2, 1, 1, 2]   # weighted toward credit card
RATE_CODES    = [1, 1, 1, 1, 2, 3]  # weighted toward standard rate


@dataclass
class TripEvent:
    event_id:         str
    event_time:       str       # ISO-8601 UTC
    vendor_id:        int
    pickup_location:  int
    dropoff_location: int
    passenger_count:  int
    trip_distance:    float
    fare_amount:      float
    tip_amount:       float
    total_amount:     float
    payment_type:     int
    rate_code:        int

    def to_dict(self) -> dict:
        return asdict(self)


def _fare_for_distance(distance: float) -> float:
    """Approximate NYC meter: $3.50 base + $2.50/mile."""
    return round(3.50 + distance * 2.50 + random.uniform(-1, 2), 2)


def generate_event() -> TripEvent:
    distance = round(random.lognormvariate(1.2, 0.8), 2)   # log-normal trip distances
    fare     = _fare_for_distance(distance)
    tip      = round(fare * random.uniform(0, 0.3), 2) if random.random() > 0.2 else 0.0

    return TripEvent(
        event_id=str(uuid.uuid4()),
        event_time=datetime.now(timezone.utc).isoformat(),
        vendor_id=random.choice(VENDOR_IDS),
        pickup_location=random.choice(PICKUP_ZONES),
        dropoff_location=random.choice(DROPOFF_ZONES),
        passenger_count=random.choices([1, 2, 3, 4], weights=[60, 20, 12, 8])[0],
        trip_distance=distance,
        fare_amount=fare,
        tip_amount=tip,
        total_amount=round(fare + tip + 0.50, 2),  # $0.50 MTA tax
        payment_type=random.choice(PAYMENT_TYPES),
        rate_code=random.choice(RATE_CODES),
    )


def events_per_second(hour: int) -> int:
    """Return target throughput based on NYC taxi demand patterns."""
    if 7 <= hour <= 9 or 17 <= hour <= 20:
        return 200
    if 10 <= hour <= 16:
        return 80
    if 21 <= hour <= 23 or hour == 0:
        return 40
    return 10   # 1–5 AM


def generate_batch(size: int) -> list[TripEvent]:
    return [generate_event() for _ in range(size)]
