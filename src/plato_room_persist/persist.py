"""JSONL room event journal."""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass
from typing import Callable, Optional


@dataclass
class RoomEvent:
    """A single room event."""

    event_type: str
    room: str
    agent: str = ""
    content: str = ""
    timestamp: float = 0.0


class RoomJournal:
    """Append-only journal of room events, persisted as JSON Lines.

    Events are always kept in memory. When ``path`` is given, every event is
    also appended to that file, one JSON object per line, and an existing file
    is loaded when the journal is opened.

    The clock is injectable so that callers (and tests) can control the
    timestamps that are written to the journal.
    """

    def __init__(
        self,
        path: Optional[str] = None,
        *,
        clock: Callable[[], float] = time.time,
    ):
        self.path = path
        self._clock = clock
        self._events: list[dict] = []
        if path and os.path.exists(path):
            self._load()

    def record(
        self,
        event_type: str,
        room: str,
        agent: str = "",
        content: str = "",
    ) -> dict:
        """Append an event to the journal and return it."""
        event = RoomEvent(event_type, room, agent, content, self._clock())
        payload = {
            "type": event.event_type,
            "room": event.room,
            "agent": event.agent,
            "content": event.content,
            "timestamp": event.timestamp,
        }
        self._events.append(payload)
        if self.path:
            with open(self.path, "a") as handle:
                handle.write(json.dumps(payload) + "\n")
        return payload

    def enter(self, room: str, agent: str) -> dict:
        """Record that an agent entered a room."""
        return self.record("enter", room, agent)

    def leave(self, room: str, agent: str) -> dict:
        """Record that an agent left a room."""
        return self.record("leave", room, agent)

    def message(self, room: str, agent: str, content: str) -> dict:
        """Record a message sent by an agent."""
        return self.record("message", room, agent, content)

    def state_change(self, room: str, content: str) -> dict:
        """Record a room state change (not attributed to an agent)."""
        return self.record("state_change", room, content=content)

    def events_since(self, timestamp: float) -> list[dict]:
        """Events recorded at or after ``timestamp``."""
        return [e for e in self._events if e.get("timestamp", 0) >= timestamp]

    def agents_in_room(self, room: str) -> list[str]:
        """Agents currently in ``room``, ordered by their most recent enter."""
        agents: list[str] = []
        for event in self._events:
            if event["room"] != room:
                continue
            if event["type"] == "enter":
                if event["agent"] not in agents:
                    agents.append(event["agent"])
            elif event["type"] == "leave" and event["agent"] in agents:
                agents.remove(event["agent"])
        return agents

    def to_jsonl(self) -> str:
        """The journal rendered as JSON Lines (without a trailing newline)."""
        return "\n".join(json.dumps(e) for e in self._events)

    def _load(self) -> None:
        with open(self.path) as handle:
            for line in handle:
                line = line.strip()
                if line:
                    self._events.append(json.loads(line))

    def compact(self, max_events: int = 10000) -> None:
        """Keep only the newest ``max_events`` events.

        ``max_events`` of zero or less discards every event. When the journal
        is backed by a file, the file is rewritten with the retained events.
        """
        if len(self._events) > max_events:
            self._events = self._events[-max_events:] if max_events > 0 else []
            if self.path:
                with open(self.path, "w") as handle:
                    for event in self._events:
                        handle.write(json.dumps(event) + "\n")

    @property
    def stats(self) -> dict:
        """Summary counters for the journal."""
        rooms = {e["room"] for e in self._events}
        return {
            "total": len(self._events),
            "rooms": len(rooms),
            "last_ts": self._events[-1]["timestamp"] if self._events else 0,
        }
