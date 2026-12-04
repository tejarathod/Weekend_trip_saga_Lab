import asyncio
import unittest

from trip_saga_lab import (
    BookingEvent,
    BookingStep,
    IdempotencyRegistry,
    NonRefundablePivotError,
    TripContext,
    TripEventBus,
    TripSagaOrchestrator,
    book_cab,
    book_concert_ticket,
    book_flight,
    book_hotel,
    build_choreographed_trip,
    cancel_cab,
    cancel_flight,
    cancel_hotel,
    cannot_refund_concert,
)


def default_steps() -> list[BookingStep]:
    return [
        BookingStep("book_flight", book_flight, cancel_flight),
        BookingStep("book_hotel", book_hotel, cancel_hotel),
        BookingStep("book_cab", book_cab, cancel_cab),
        BookingStep("book_concert", book_concert_ticket, cannot_refund_concert),
    ]


class TestOrchestration(unittest.TestCase):
    def test_scenario_a_cab_failure_rolls_back_lifo(self):
        ctx = TripContext(fail_cab=True)
        orch = TripSagaOrchestrator(default_steps(), IdempotencyRegistry())
        asyncio.run(orch.execute(ctx))
        self.assertEqual(orch.status, "ROLLED_BACK")
        self.assertIsNone(ctx.flight_ref)
        self.assertIsNone(ctx.hotel_ref)
        self.assertIsNone(ctx.concert_ref)
        self.assertIn("No cabs", ctx.failure_reason)

    def test_scenario_c_happy_path_crosses_pivot(self):
        ctx = TripContext(fail_cab=False)
        orch = TripSagaOrchestrator(default_steps(), IdempotencyRegistry())
        asyncio.run(orch.execute(ctx))
        self.assertEqual(orch.status, "COMPLETED")
        self.assertTrue(ctx.flight_ref.startswith("FLT-"))
        self.assertTrue(ctx.hotel_ref.startswith("HTL-"))
        self.assertTrue(ctx.cab_ref.startswith("CAB-"))
        self.assertTrue(ctx.concert_ref.startswith("VIP-"))


class TestChoreography(unittest.TestCase):
    def test_scenario_b_cab_failure_emits_compensation_events(self):
        ctx = TripContext(fail_cab=True)
        bus = TripEventBus(IdempotencyRegistry())
        build_choreographed_trip(bus)
        asyncio.run(bus.publish(BookingEvent("TripRequested", ctx.correlation_id), ctx))
        self.assertEqual(
            bus.event_log,
            ["TripRequested", "FlightBooked", "HotelBooked",
             "CabBookingFailed", "HotelCancelled", "FlightCancelled"],
        )
        self.assertIsNone(ctx.flight_ref)
        self.assertIsNone(ctx.hotel_ref)
        self.assertIsNone(ctx.concert_ref)

    def test_duplicate_event_is_ignored(self):
        ctx = TripContext(fail_cab=False)
        bus = TripEventBus(IdempotencyRegistry())
        build_choreographed_trip(bus)
        event = BookingEvent("TripRequested", ctx.correlation_id)
        asyncio.run(bus.publish(event, ctx))
        first_log = list(bus.event_log)
        asyncio.run(bus.publish(event, ctx))
        self.assertEqual(bus.event_log, first_log)


class TestChallenges(unittest.TestCase):
    def test_challenge_1_misplaced_pivot_cannot_be_undone(self):
        steps = default_steps()
        steps.insert(0, steps.pop())  # move concert to index 0
        ctx = TripContext(fail_cab=True)
        orch = TripSagaOrchestrator(steps, IdempotencyRegistry())
        with self.assertRaises(NonRefundablePivotError):
            asyncio.run(orch.execute(ctx))
        self.assertIsNotNone(ctx.concert_ref)  # money lost

    def test_challenge_2_retry_does_not_double_book(self):
        calls = {"flight": 0}

        async def counting_flight(ctx):
            calls["flight"] += 1
            return await book_flight(ctx)

        steps = default_steps()
        steps[0] = BookingStep("book_flight", counting_flight, cancel_flight)
        ctx = TripContext(fail_cab=False)
        orch = TripSagaOrchestrator(steps, IdempotencyRegistry())
        asyncio.run(orch.execute(ctx))
        first_refs = (ctx.flight_ref, ctx.hotel_ref, ctx.cab_ref, ctx.concert_ref)
        asyncio.run(orch.execute(ctx))
        self.assertEqual(calls["flight"], 1)
        self.assertEqual(orch.status, "COMPLETED")
        self.assertEqual((ctx.flight_ref, ctx.hotel_ref, ctx.cab_ref, ctx.concert_ref), first_refs)

    def test_cannot_refund_concert_raises(self):
        with self.assertRaises(NonRefundablePivotError):
            asyncio.run(cannot_refund_concert(TripContext()))


if __name__ == "__main__":
    unittest.main()
