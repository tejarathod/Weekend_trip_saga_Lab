from __future__ import annotations

import asyncio
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable
import uuid


# ===========================================================================
# 1. Shared Domain Context & Idempotency Store
# ===========================================================================
@dataclass
class TripContext:
    trip_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    correlation_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    traveler: str = "Ravi"
    origin: str = "BLR"
    destination: str = "GOA"
    fail_cab: bool = True
    flight_ref: str | None = None
    hotel_ref: str | None = None
    cab_ref: str | None = None
    concert_ref: str | None = None
    failure_reason: str | None = None


class NonRefundablePivotError(RuntimeError):
    """Raised if a workflow attempts to undo an irreversible pivot step."""


class IdempotencyRegistry:
    def __init__(self) -> None:
        self._records: dict[str, dict[str, Any]] = {}

    async def has_succeeded(self, key: str) -> bool:
        return key in self._records

    async def get_cached(self, key: str) -> dict[str, Any] | None:
        return self._records.get(key)

    async def record_success(self, key: str, outcome: dict[str, Any]) -> None:
        self._records[key] = outcome


# ===========================================================================
# 2. Service Operations (Compensatable Steps 1-3 + Pivot Step 4)
# ===========================================================================
async def book_flight(ctx: TripContext) -> dict[str, Any]:
    ref = f"FLT-{ctx.trip_id[:6].upper()}"
    print(f"  [Airline] Booked flight {ref} ({ctx.origin} -> {ctx.destination}, Rs. 6,000)")
    return {"flight_ref": ref}


async def cancel_flight(ctx: TripContext) -> dict[str, Any]:
    if not ctx.flight_ref:
        return {"flight_refunded": False}
    print(f"  [Airline] Cancelled flight {ctx.flight_ref} -> Refunded Rs. 6,000")
    return {"flight_ref": None, "flight_refunded": True}


async def book_hotel(ctx: TripContext) -> dict[str, Any]:
    ref = f"HTL-{ctx.trip_id[:6].upper()}"
    print(f"  [Hotel] Reserved resort {ref} in {ctx.destination} (Rs. 8,000)")
    return {"hotel_ref": ref}


async def cancel_hotel(ctx: TripContext) -> dict[str, Any]:
    if not ctx.hotel_ref:
        return {"hotel_refunded": False}
    print(f"  [Hotel] Cancelled reservation {ctx.hotel_ref} -> Refunded Rs. 8,000")
    return {"hotel_ref": None, "hotel_refunded": True}


async def book_cab(ctx: TripContext) -> dict[str, Any]:
    if ctx.fail_cab:
        print(f"  [Cab] Requesting airport pickup in {ctx.destination} -> FAILED!")
        raise RuntimeError("No cabs available at Goa airport")
    ref = f"CAB-{ctx.trip_id[:6].upper()}"
    print(f"  [Cab] Confirmed airport pickup {ref} (Rs. 1,200)")
    return {"cab_ref": ref}


async def cancel_cab(ctx: TripContext) -> dict[str, Any]:
    if not ctx.cab_ref:
        return {"cab_refunded": False}
    print(f"  [Cab] Cancelled pickup {ctx.cab_ref} -> Refunded Rs. 1,200")
    return {"cab_ref": None, "cab_refunded": True}


async def book_concert_ticket(ctx: TripContext) -> dict[str, Any]:
    ref = f"VIP-{ctx.trip_id[:6].upper()}"
    print(f"  [Concert - PIVOT] Issued NON-REFUNDABLE pass {ref} (Rs. 3,500)")
    return {"concert_ref": ref}


async def cannot_refund_concert(ctx: TripContext) -> dict[str, Any]:
    raise NonRefundablePivotError("Concert tickets are non-refundable once issued!")


# ===========================================================================
# 3. Pattern A: Orchestration (Central Travel Agent Coordinator)
# ===========================================================================
StepAction = Callable[[TripContext], Awaitable[dict[str, Any]]]


@dataclass
class BookingStep:
    name: str
    forward: StepAction
    compensate: StepAction


class TripSagaOrchestrator:
    def __init__(self, steps: list[BookingStep], idem: IdempotencyRegistry) -> None:
        self.steps = steps
        self.idem = idem
        self.status = "PENDING"

    async def execute(self, ctx: TripContext) -> TripContext:
        self.status = "RUNNING"
        completed: list[BookingStep] = []

        for step in self.steps:
            idem_key = f"{ctx.trip_id}:{step.name}:FORWARD"
            if await self.idem.has_succeeded(idem_key):
                cached = await self.idem.get_cached(idem_key) or {}
                for k, v in cached.items():
                    setattr(ctx, k, v)
                completed.append(step)
                continue

            try:
                updates = await step.forward(ctx)
                for k, v in updates.items():
                    setattr(ctx, k, v)
                await self.idem.record_success(idem_key, updates)
                completed.append(step)
            except Exception as exc:
                ctx.failure_reason = str(exc)
                print(f"  [Orchestrator] '{step.name}' failed ({exc}). Rolling back in LIFO order...")
                await self._rollback(ctx, completed)
                self.status = "ROLLED_BACK"
                return ctx

        self.status = "COMPLETED"
        return ctx

    async def _rollback(self, ctx: TripContext, completed: list[BookingStep]) -> None:
        self.status = "COMPENSATING"
        for step in reversed(completed):
            comp_key = f"{ctx.trip_id}:{step.name}:COMPENSATE"
            if await self.idem.has_succeeded(comp_key):
                continue
            updates = await step.compensate(ctx)
            for k, v in updates.items():
                setattr(ctx, k, v)
            await self.idem.record_success(comp_key, updates)


# ===========================================================================
# 4. Pattern B: Choreography (Event-Driven Pub/Sub Without Orchestrator)
# ===========================================================================
EventHandler = Callable[["BookingEvent", TripContext], Awaitable[None]]


@dataclass(frozen=True)
class BookingEvent:
    event_type: str
    correlation_id: str
    causation_id: str | None = None
    data: dict[str, Any] = field(default_factory=dict)
    event_id: str = field(default_factory=lambda: str(uuid.uuid4()))


class TripEventBus:
    def __init__(self, idem: IdempotencyRegistry) -> None:
        self._handlers: dict[str, list[EventHandler]] = defaultdict(list)
        self._idem = idem
        self.event_log: list[str] = []

    def subscribe(self, event_type: str, handler: EventHandler) -> None:
        self._handlers[event_type].append(handler)

    async def publish(self, event: BookingEvent, ctx: TripContext) -> None:
        dedup_key = f"event:{event.event_id}"
        if await self._idem.has_succeeded(dedup_key):
            return
        await self._idem.record_success(dedup_key, {"event_type": event.event_type})
        self.event_log.append(event.event_type)
        for handler in self._handlers.get(event.event_type, []):
            await handler(event, ctx)


def build_choreographed_trip(bus: TripEventBus) -> None:
    async def on_trip_requested(event: BookingEvent, ctx: TripContext) -> None:
        updates = await book_flight(ctx)
        ctx.flight_ref = updates["flight_ref"]
        await bus.publish(BookingEvent("FlightBooked", event.correlation_id, event.event_id), ctx)

    async def on_flight_booked(event: BookingEvent, ctx: TripContext) -> None:
        updates = await book_hotel(ctx)
        ctx.hotel_ref = updates["hotel_ref"]
        await bus.publish(BookingEvent("HotelBooked", event.correlation_id, event.event_id), ctx)

    async def on_hotel_booked(event: BookingEvent, ctx: TripContext) -> None:
        try:
            updates = await book_cab(ctx)
            ctx.cab_ref = updates["cab_ref"]
            await bus.publish(BookingEvent("CabBooked", event.correlation_id, event.event_id), ctx)
        except Exception as exc:
            ctx.failure_reason = str(exc)
            await bus.publish(BookingEvent("CabBookingFailed", event.correlation_id, event.event_id), ctx)

    async def on_cab_booked(event: BookingEvent, ctx: TripContext) -> None:
        # Pivot Step runs ONLY after all reversible steps succeed
        updates = await book_concert_ticket(ctx)
        ctx.concert_ref = updates["concert_ref"]
        await bus.publish(BookingEvent("ConcertBooked", event.correlation_id, event.event_id), ctx)

    async def on_cab_failed(event: BookingEvent, ctx: TripContext) -> None:
        updates = await cancel_hotel(ctx)
        ctx.hotel_ref = updates["hotel_ref"]
        await bus.publish(BookingEvent("HotelCancelled", event.correlation_id, event.event_id), ctx)

    async def on_hotel_cancelled(event: BookingEvent, ctx: TripContext) -> None:
        updates = await cancel_flight(ctx)
        ctx.flight_ref = updates["flight_ref"]
        await bus.publish(BookingEvent("FlightCancelled", event.correlation_id, event.event_id), ctx)

    bus.subscribe("TripRequested", on_trip_requested)
    bus.subscribe("FlightBooked", on_flight_booked)
    bus.subscribe("HotelBooked", on_hotel_booked)
    bus.subscribe("CabBooked", on_cab_booked)
    bus.subscribe("CabBookingFailed", on_cab_failed)
    bus.subscribe("HotelCancelled", on_hotel_cancelled)


# ===========================================================================
# 5. Runnable Classroom Demonstration
# ===========================================================================
async def main() -> None:
    steps = [
        BookingStep("book_flight", book_flight, cancel_flight),
        BookingStep("book_hotel", book_hotel, cancel_hotel),
        BookingStep("book_cab", book_cab, cancel_cab),
        BookingStep("book_concert", book_concert_ticket, cannot_refund_concert),
    ]

    print("=== SCENARIO A: ORCHESTRATION WITH CAB FAILURE (LIFO ROLLBACK) ===")
    ctx_a = TripContext(fail_cab=True)
    orch_a = TripSagaOrchestrator(steps, IdempotencyRegistry())
    await orch_a.execute(ctx_a)
    print(f"  Result -> status={orch_a.status}, flight={ctx_a.flight_ref}, hotel={ctx_a.hotel_ref}, concert={ctx_a.concert_ref}\n")

    print("=== SCENARIO B: CHOREOGRAPHY WITH CAB FAILURE (EVENT COMPENSATION) ===")
    ctx_b = TripContext(fail_cab=True)
    bus_b = TripEventBus(IdempotencyRegistry())
    build_choreographed_trip(bus_b)
    await bus_b.publish(BookingEvent("TripRequested", ctx_b.correlation_id), ctx_b)
    print(f"  Events -> {' -> '.join(bus_b.event_log)}")
    print(f"  Result -> flight={ctx_b.flight_ref}, hotel={ctx_b.hotel_ref}, concert={ctx_b.concert_ref}\n")

    print("=== SCENARIO C: FULL SUCCESS CROSSING PIVOT CONCERT STEP ===")
    ctx_c = TripContext(fail_cab=False)
    orch_c = TripSagaOrchestrator(steps, IdempotencyRegistry())
    await orch_c.execute(ctx_c)
    print(f"  Result -> status={orch_c.status}, flight={ctx_c.flight_ref}, hotel={ctx_c.hotel_ref}, cab={ctx_c.cab_ref}, concert={ctx_c.concert_ref}")


if __name__ == "__main__":
    asyncio.run(main())