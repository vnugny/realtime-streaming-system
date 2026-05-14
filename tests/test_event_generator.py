from producer.event_generator import (
    TripEvent, events_per_second, generate_batch, generate_event,
)


class TestGenerateEvent:
    def test_returns_trip_event(self):
        event = generate_event()
        assert isinstance(event, TripEvent)

    def test_event_has_uuid(self):
        e1, e2 = generate_event(), generate_event()
        assert e1.event_id != e2.event_id

    def test_fare_amount_positive(self):
        for _ in range(20):
            assert generate_event().fare_amount > 0

    def test_trip_distance_positive(self):
        for _ in range(20):
            assert generate_event().trip_distance > 0

    def test_passenger_count_in_range(self):
        for _ in range(50):
            assert 1 <= generate_event().passenger_count <= 4

    def test_vendor_id_valid(self):
        for _ in range(20):
            assert generate_event().vendor_id in (1, 2)

    def test_total_amount_gte_fare(self):
        for _ in range(20):
            e = generate_event()
            assert e.total_amount >= e.fare_amount

    def test_to_dict_serializable(self):
        import json
        event = generate_event()
        d = event.to_dict()
        assert json.dumps(d)   # must not raise


class TestEventsPerSecond:
    def test_peak_morning(self):
        assert events_per_second(8) == 200

    def test_peak_evening(self):
        assert events_per_second(18) == 200

    def test_midday(self):
        assert events_per_second(12) == 80

    def test_late_night(self):
        assert events_per_second(3) == 10

    def test_all_hours_positive(self):
        for h in range(24):
            assert events_per_second(h) > 0


class TestGenerateBatch:
    def test_batch_size(self):
        assert len(generate_batch(10)) == 10

    def test_all_unique_ids(self):
        batch = generate_batch(100)
        ids = {e.event_id for e in batch}
        assert len(ids) == 100
