from dataclasses import dataclass

import pytest
from fractal_commands import Command, CommandBus, CommandHandler, NoCommandHandlerError
from fractal_core import FractalException

from fractal_events import (
    CommandBusProjector,
    EventCommandMapper,
    EventProcessMapper,
    ReceivingEvent,
    SendingEvent,
)


@dataclass
class Rebuild(Command):
    road_id: str


class RebuildHandler(CommandHandler[Rebuild]):
    command = Rebuild

    def __init__(self):
        self.handled = []

    def handle(self, command: Rebuild):
        self.handled.append(command)


@dataclass
class RoadAdded(SendingEvent):
    command: Command
    road_id: str

    @property
    def object_id(self):
        return self.road_id

    @property
    def aggregate_root_id(self):
        return self.road_id

    @property
    def aggregate_root_type(self):
        return "Road"


@dataclass
class Unmapped(SendingEvent):
    command: Command

    @property
    def object_id(self):
        return "x"

    @property
    def aggregate_root_id(self):
        return "x"

    @property
    def aggregate_root_type(self):
        return "X"


@dataclass
class RoadImported(ReceivingEvent):
    road_id: str

    def to_command(self):
        return Rebuild(road_id=self.road_id)


class RebuildOnRoadAdded(EventCommandMapper):
    def mappers(self):
        return {RoadAdded: [lambda e: Rebuild(road_id=e.road_id)]}


class RebuildTwice(EventCommandMapper):
    def mappers(self):
        return {
            RoadAdded: [
                lambda e: [Rebuild(road_id=e.road_id), Rebuild(road_id=e.road_id)]
            ]
        }


class MapsToNothing(EventCommandMapper):
    def mappers(self):
        return {RoadAdded: [lambda e: None]}


def make(mappers, **kwargs):
    handler = RebuildHandler()
    bus = CommandBus()
    bus.add_handler(handler)
    return CommandBusProjector(lambda: bus, mappers, **kwargs), handler


def test_a_mapped_event_becomes_a_command():
    projector, handler = make([RebuildOnRoadAdded])

    projector.project("s1", RoadAdded(Command(), "1"))

    assert [c.road_id for c in handler.handled] == ["1"]


def test_a_mapper_may_return_several_commands():
    projector, handler = make([RebuildTwice])

    projector.project("s1", RoadAdded(Command(), "1"))

    assert len(handler.handled) == 2


def test_a_mapper_returning_none_produces_no_command():
    projector, handler = make([MapsToNothing])

    projector.project("s1", RoadAdded(Command(), "1"))

    assert handler.handled == []


def test_an_unmapped_event_is_ignored():
    projector, handler = make([RebuildOnRoadAdded])

    projector.project("s1", Unmapped(Command()))

    assert handler.handled == []


def test_a_receiving_event_converts_itself_to_a_command():
    projector, handler = make([])

    projector.project("s1", RoadImported(road_id="7"))

    assert [c.road_id for c in handler.handled] == ["7"]


def test_a_strict_projector_raises_on_an_unhandled_command():
    """`strict=True` restores the old behaviour, for whoever wants it."""
    projector = CommandBusProjector(
        lambda: CommandBus(), [RebuildOnRoadAdded], strict=True
    )

    with pytest.raises(NoCommandHandlerError):
        projector.project("s1", RoadAdded(Command(), "1"))


def test_fan_out_onto_a_lenient_bus_is_only_logged(caplog):
    projector = CommandBusProjector(
        lambda: CommandBus(strict=False), [RebuildOnRoadAdded]
    )

    projector.project("s1", RoadAdded(Command(), "1"))

    assert "no handler is registered for Rebuild" in caplog.text


# --------------------------------------------------------------------------- #
# The process path. It used to import ApplicationContext directly, which made
# this package depend on the layer above it. The context is injected now.
# --------------------------------------------------------------------------- #
class RunAProcess(EventProcessMapper):
    def mappers(self):
        return {RoadAdded: [lambda e: object()]}


def test_process_mappers_without_a_context_fail_at_construction():
    """Wiring mistakes should surface when the application is assembled.

    Not on whichever event happens to arrive first — that could be days later,
    in production, on the one code path nobody exercised.
    """
    with pytest.raises(FractalException, match="context_func"):
        CommandBusProjector(lambda: CommandBus(), [], process_mappers=[RunAProcess])


def test_process_mappers_with_a_context_construct_fine():
    projector = CommandBusProjector(
        lambda: CommandBus(),
        [],
        process_mappers=[RunAProcess],
        context_func=lambda: object(),
    )

    assert projector.process_mappers


def test_command_mappers_alone_need_no_context():
    assert CommandBusProjector(lambda: CommandBus(), [RebuildOnRoadAdded])


def test_the_process_path_does_not_import_the_application_layer():
    """fractal-events must not reach up into fractal-application.

    The check is on the module's own imports rather than on behaviour: the
    old code only touched ApplicationContext deep inside a branch, so a test
    that merely exercised the happy path would not have caught it.
    """
    import fractal_events.projectors.command_bus_projector as module

    source = open(module.__file__, encoding="utf-8").read()

    assert "application_context" not in source
    assert "ApplicationContext" not in source


# --------------------------------------------------------------------------- #
# FF-214 (FF-4 C16): merge mappers, run both kinds, a lenient projector, and a
# maximum chain depth.
# --------------------------------------------------------------------------- #
@dataclass
class Notify(Command):
    road_id: str


class NotifyHandler(CommandHandler[Notify]):
    command = Notify

    def __init__(self):
        self.handled = []

    def handle(self, command: Notify):
        self.handled.append(command)


class NotifyOnRoadAdded(EventCommandMapper):
    def mappers(self):
        return {RoadAdded: [lambda e: Notify(road_id=e.road_id)]}


def strict_bus(*handlers):
    """The application's own bus is strict; the projector must cope with it."""
    bus = CommandBus()
    for handler in handlers:
        bus.add_handler(handler)
    return bus


def test_two_mapper_classes_for_one_event_both_run():
    rebuild, notify = RebuildHandler(), NotifyHandler()
    bus = strict_bus(rebuild, notify)
    projector = CommandBusProjector(
        lambda: bus, [RebuildOnRoadAdded, NotifyOnRoadAdded]
    )

    projector.project("s1", RoadAdded(Command(), "1"))

    assert [c.road_id for c in rebuild.handled] == ["1"]
    assert [c.road_id for c in notify.handled] == ["1"]
    # The mappers are joined per event, in the order of the classes.
    assert len(projector.command_mappers[RoadAdded]) == 2


def test_merged_mappers_keep_the_order_of_their_classes():
    order = []

    class First(EventCommandMapper):
        def mappers(self):
            return {RoadAdded: [lambda e: order.append("first")]}

    class Second(EventCommandMapper):
        def mappers(self):
            return {RoadAdded: [lambda e: order.append("second")]}

    CommandBusProjector(lambda: strict_bus(), [First, Second]).project(
        "s1", RoadAdded(Command(), "1")
    )

    assert order == ["first", "second"]


def test_a_command_mapper_and_a_process_mapper_both_run(monkeypatch):
    """Before 1.2 an `elif` skipped the Processes when a command mapper matched."""
    import sys
    import types

    ran = []

    class Process:
        def run(self, ctx):
            ran.append(ctx)

    class ProcessContext(dict):
        pass

    process_module = types.ModuleType("fractal_processes.process")
    process_module.Process = Process
    context_module = types.ModuleType("fractal_processes.process_context")
    context_module.ProcessContext = ProcessContext
    monkeypatch.setitem(
        sys.modules, "fractal_processes", types.ModuleType("fractal_processes")
    )
    monkeypatch.setitem(sys.modules, "fractal_processes.process", process_module)
    monkeypatch.setitem(
        sys.modules, "fractal_processes.process_context", context_module
    )

    class RunOnRoadAdded(EventProcessMapper):
        def mappers(self):
            return {RoadAdded: [lambda e: Process()]}

    rebuild = RebuildHandler()
    bus = strict_bus(rebuild)
    projector = CommandBusProjector(
        lambda: bus,
        [RebuildOnRoadAdded],
        [RunOnRoadAdded],
        context_func=lambda: "the context",
    )

    projector.project("s1", RoadAdded(Command(), "1"))

    assert [c.road_id for c in rebuild.handled] == ["1"]
    assert len(ran) == 1
    assert ran[0]["fractal"]["context"] == "the context"


def test_a_mapped_command_without_a_handler_is_skipped_on_a_strict_bus(caplog):
    """The default projector is lenient even when the bus it is given is not.

    The other mapper for the same event still runs.
    """
    notify = NotifyHandler()
    bus = strict_bus(notify)  # nothing handles Rebuild
    projector = CommandBusProjector(
        lambda: bus, [RebuildOnRoadAdded, NotifyOnRoadAdded]
    )

    projector.project("s1", RoadAdded(Command(), "1"))

    assert "no handler is registered for Rebuild" in caplog.text
    assert [c.road_id for c in notify.handled] == ["1"]


def test_leniency_covers_only_the_mapped_command():
    """A handler that dispatches something unhandled is a real wiring mistake."""
    bus = CommandBus()

    class RebuildThenNotify(CommandHandler[Rebuild]):
        command = Rebuild

        def handle(self, command):
            bus.handle(Notify(road_id=command.road_id))  # nothing handles Notify

    bus.add_handler(RebuildThenNotify())
    projector = CommandBusProjector(lambda: bus, [RebuildOnRoadAdded])

    with pytest.raises(NoCommandHandlerError):
        projector.project("s1", RoadAdded(Command(), "1"))


def test_an_event_at_the_maximum_depth_maps_nothing(caplog):
    projector, handler = make([RebuildOnRoadAdded], max_depth=3)

    projector.project("s1", RoadAdded(Command(), "below", depth=2))
    projector.project("s1", RoadAdded(Command(), "at", depth=3))

    assert [c.road_id for c in handler.handled] == ["below"]
    assert "3 links deep" in caplog.text


def test_a_chain_that_raises_its_own_event_stops_at_the_maximum_depth(caplog):
    """A workflow that publishes the event that started it.

    Each handled Rebuild raises another RoadAdded, which continues the chain
    (one link deeper) through the context variable. Without a maximum this
    recurses until the stack is full.
    """
    bus = CommandBus()
    projector = CommandBusProjector(lambda: bus, [RebuildOnRoadAdded])
    depths = []

    class Loop(CommandHandler[Rebuild]):
        command = Rebuild

        def handle(self, command):
            event = RoadAdded(Command(), command.road_id)
            depths.append(event.depth)
            projector.project("s1", event)

    bus.add_handler(Loop())

    projector.project("s1", RoadAdded(Command(), "1"))

    assert depths == list(range(1, 11))
    assert "the maximum is 10" in caplog.text
