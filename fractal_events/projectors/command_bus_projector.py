import logging
from collections import defaultdict
from typing import Any, Callable, Dict, List, Optional, Type

from fractal_commands import CommandBus
from fractal_core import FractalException

from fractal_events.causation import caused_by
from fractal_events.event import (
    Event,
    EventCommandMapper,
    EventProcessMapper,
    ReceivingEvent,
)
from fractal_events.event_projector import EventProjector

logger = logging.getLogger(__name__)

#: How long a chain may get before the projector stops following it. Depth 0 is
#: an event nothing caused; each event raised while handling another is one
#: deeper (see fractal_events.causation). An event at this depth is still
#: published, stored and sent to the other projectors, but nothing is mapped
#: from it any more.
DEFAULT_MAX_DEPTH = 10


def _merge(mapper_classes) -> Dict[Type[Event], List[Callable]]:
    """Join the mappers of every class, per event, in the order given.

    Two classes mapping the same event must both run: a read model and a
    workflow trigger, or two triggers, are unrelated and know nothing of each
    other. A dict comprehension let the second silently replace the first.
    """
    merged: Dict[Type[Event], List[Callable]] = defaultdict(list)
    for m in mapper_classes:
        for event, mappers in m().mappers().items():
            merged[event].extend(mappers)
    return dict(merged)


class CommandBusProjector(EventProjector):
    """Turns events back into commands.

    Two mapping styles. ``command_mappers`` translate an event into one or more
    commands and put them straight on the bus. ``process_mappers`` translate it
    into a Process — a stateful workflow — and run that instead.

    Fan-out legitimately produces commands this deployment has no handler for,
    so the projector is lenient by itself (``strict=False``, the default): a
    mapped command without a handler is logged at ERROR and skipped. That does
    not depend on the bus it is given, which is usually the application's own,
    strict one — right for a service call, where a missing handler means the
    application is wired wrong, but wrong here, where it may just mean this
    service does not care about that event. Only the mapped command itself is
    checked: a handler that dispatches something unhandled still fails.

    Chains are cut off at ``max_depth`` (default 10): an event that deep is
    logged at ERROR and nothing is mapped from it, so a workflow that raises
    the event that started it stops instead of filling the stack.
    """

    def __init__(
        self,
        command_bus_func: Callable[[], CommandBus],
        # Mapper *classes*, not instances — the constructor calls each one. The
        # annotation used to say instances, which type-checked fine right up to
        # the TypeError at runtime.
        command_mappers: List[Type[EventCommandMapper]],
        process_mappers: Optional[List[Type[EventProcessMapper]]] = None,
        context_func: Optional[Callable[[], Any]] = None,
        *,
        strict: bool = False,
        max_depth: int = DEFAULT_MAX_DEPTH,
    ):
        self.command_bus_func = command_bus_func
        self.context_func = context_func
        self.strict = strict
        self.max_depth = max_depth
        self.command_mappers = _merge(command_mappers)
        self.process_mappers = _merge(process_mappers or [])
        if self.process_mappers and context_func is None:
            # Checked here rather than where the Process runs: this is a wiring
            # mistake, and a wiring mistake should surface when the application
            # is assembled, not on whichever event happens to arrive first.
            raise FractalException(
                f"{type(self).__name__} was given process mappers but no "
                "`context_func`, so a Process would have no application context "
                "to run against"
            )

    def project(self, id: str, event: Event):
        """Run every command and Process mapped to `event`, as its descendants.

        Both kinds run when both are mapped: a command mapper (a read model,
        say) no longer hides the Processes chained to the same event. Events
        raised meanwhile continue `event`'s chain (see fractal_events.causation).
        Mappers of several classes for the same event all run, in order.
        """
        depth = int(getattr(event, "depth", 0) or 0)
        if depth >= self.max_depth:
            logger.error(
                "%s is %d links deep (correlation_id %s), the maximum is %d: "
                "nothing is mapped from it, so the chain stops here. A workflow "
                "or handler probably raises the event that started it.",
                type(event).__name__,
                depth,
                getattr(event, "correlation_id", "") or "-",
                self.max_depth,
            )
            return

        with caused_by(event):
            if isinstance(event, ReceivingEvent):
                self._handle(event.to_command())
                return

            for mapper in self.command_mappers.get(event.__class__, ()):
                commands = mapper(event)
                for command in (
                    commands if type(commands) is list else [commands]
                ):  # backwards compatibility
                    if command is not None:  # Skip None returns
                        self._handle(command)

            if event.__class__ in self.process_mappers:
                self._run_processes(event)

    def _handle(self, command):
        """Put one mapped command on the bus, or log and skip it if unhandled.

        Checked here rather than by catching NoCommandHandlerError: that would
        also swallow a miss deep inside a handler that does have one, which is a
        real wiring mistake.
        """
        bus = self.command_bus_func()
        handlers = getattr(bus, "handlers", None)
        if (
            not self.strict
            and handlers is not None
            and not handlers.get(type(command).__name__)
        ):
            logger.error(
                "no handler is registered for %s, mapped from an event, so it "
                "was skipped",
                type(command).__name__,
            )
            return
        bus.handle(command)

    def _run_processes(self, event: Event):
        """Run the Processes mapped to this event.

        The imports are deliberately local. fractal-processes is an optional
        dependency — an application that only uses command mappers should not
        have to install a process engine — so nothing may import it at module
        load time.

        The application context arrives through ``context_func`` rather than
        being imported. Reaching for it directly would make this package, which
        sits below the application layer, depend on the layer above it for one
        constructor call; the two construction sites both live up there and can
        simply hand it down.
        """
        from fractal_processes.process import Process
        from fractal_processes.process_context import ProcessContext

        for mapper in self.process_mappers[event.__class__]:
            process = mapper(event)
            if not isinstance(process, Process):
                continue
            ctx = ProcessContext({"fractal": {"context": self.context_func()}})
            process.run(ctx)
