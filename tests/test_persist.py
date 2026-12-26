"""Tests for the JSONL room event journal."""

import json
from pathlib import Path

import pytest

from plato_room_persist import RoomJournal
from plato_room_persist.persist import RoomEvent


class FakeClock:
    """Deterministic clock: every call advances by ``step`` seconds."""

    def __init__(self, start: float = 1000.0, step: float = 1.0):
        self.now = start
        self.step = step

    def __call__(self) -> float:
        self.now += self.step
        return self.now


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
def journal(clock):
    """An in-memory journal driven by a deterministic clock."""
    return RoomJournal(clock=clock)


@pytest.fixture
def journal_path(tmp_path):
    """Path of a journal file that does not exist yet."""
    return str(tmp_path / "journal.jsonl")


# --------------------------------------------------------------------------
# Recording
# --------------------------------------------------------------------------


def test_record_returns_the_expected_shape(journal):
    event = journal.record("message", "room-a", "alice", "hello")
    assert event["type"] == "message"
    assert event["room"] == "room-a"
    assert event["agent"] == "alice"
    assert event["content"] == "hello"
    assert isinstance(event["timestamp"], float)


def test_record_contains_exactly_the_expected_keys(journal):
    event = journal.record("ping", "room-a")
    assert set(event) == {"type", "room", "agent", "content", "timestamp"}


def test_record_defaults_agent_and_content_to_empty(journal):
    event = journal.record("ping", "room-a")
    assert event["agent"] == ""
    assert event["content"] == ""


def test_record_appends_to_the_journal(journal):
    journal.record("ping", "room-a")
    journal.record("ping", "room-a")
    assert journal.stats["total"] == 2


def test_record_uses_the_injected_clock(journal, clock):
    event = journal.record("ping", "room-a")
    assert event["timestamp"] == 1001.0
    assert clock.now == 1001.0


def test_timestamps_increase_monotonically(journal):
    timestamps = [journal.record("ping", "room-a")["timestamp"] for _ in range(5)]
    assert timestamps == sorted(timestamps)
    assert len(set(timestamps)) == 5


def test_arbitrary_event_types_are_preserved(journal):
    event = journal.record("custom_event", "room-a")
    assert event["type"] == "custom_event"


def test_enter_records_an_enter_event(journal):
    event = journal.enter("room-a", "alice")
    assert event["type"] == "enter"
    assert event["room"] == "room-a"
    assert event["agent"] == "alice"


def test_leave_records_a_leave_event(journal):
    event = journal.leave("room-a", "alice")
    assert event["type"] == "leave"
    assert event["agent"] == "alice"


def test_message_records_the_content(journal):
    event = journal.message("room-a", "alice", "hello")
    assert event["type"] == "message"
    assert event["content"] == "hello"


def test_state_change_is_not_attributed_to_an_agent(journal):
    event = journal.state_change("room-a", "lights off")
    assert event["type"] == "state_change"
    assert event["content"] == "lights off"
    assert event["agent"] == ""


# --------------------------------------------------------------------------
# events_since
# --------------------------------------------------------------------------


def test_events_since_includes_the_boundary(journal):
    first = journal.record("ping", "room-a")
    journal.record("ping", "room-a")
    events = journal.events_since(first["timestamp"])
    assert len(events) == 2


def test_events_since_excludes_earlier_events(journal):
    first = journal.record("ping", "room-a")
    second = journal.record("ping", "room-a")
    events = journal.events_since(second["timestamp"])
    assert [event["timestamp"] for event in events] == [second["timestamp"]]
    assert first["timestamp"] < second["timestamp"]


def test_events_since_returns_empty_for_a_future_timestamp(journal):
    journal.record("ping", "room-a")
    assert journal.events_since(10_000.0) == []


def test_events_since_on_an_empty_journal(journal):
    assert journal.events_since(0.0) == []


# --------------------------------------------------------------------------
# agents_in_room
# --------------------------------------------------------------------------


def test_agents_in_room_on_an_empty_journal(journal):
    assert journal.agents_in_room("room-a") == []


def test_agents_in_room_lists_agents_in_enter_order(journal):
    journal.enter("room-a", "alice")
    journal.enter("room-a", "bob")
    assert journal.agents_in_room("room-a") == ["alice", "bob"]


def test_agents_in_room_excludes_agents_that_left(journal):
    journal.enter("room-a", "alice")
    journal.enter("room-a", "bob")
    journal.leave("room-a", "alice")
    assert journal.agents_in_room("room-a") == ["bob"]


def test_agents_in_room_has_no_duplicates_after_reentering(journal):
    journal.enter("room-a", "alice")
    journal.leave("room-a", "alice")
    journal.enter("room-a", "alice")
    assert journal.agents_in_room("room-a") == ["alice"]


def test_agents_in_room_orders_by_most_recent_enter(journal):
    journal.enter("room-a", "alice")
    journal.enter("room-a", "bob")
    journal.leave("room-a", "alice")
    journal.enter("room-a", "alice")
    assert journal.agents_in_room("room-a") == ["bob", "alice"]


def test_agents_in_room_is_scoped_to_a_single_room(journal):
    journal.enter("room-a", "alice")
    journal.enter("room-b", "bob")
    assert journal.agents_in_room("room-a") == ["alice"]
    assert journal.agents_in_room("room-b") == ["bob"]


def test_agents_in_room_ignores_leave_without_enter(journal):
    journal.leave("room-a", "ghost")
    assert journal.agents_in_room("room-a") == []


def test_agents_in_room_handles_repeated_leave(journal):
    journal.enter("room-a", "alice")
    journal.leave("room-a", "alice")
    journal.leave("room-a", "alice")
    assert journal.agents_in_room("room-a") == []


def test_agents_in_room_ignores_non_occupancy_events(journal):
    journal.enter("room-a", "alice")
    journal.message("room-a", "bob", "hi")
    journal.state_change("room-a", "lights off")
    assert journal.agents_in_room("room-a") == ["alice"]


def test_agents_in_room_is_empty_after_everyone_leaves(journal):
    journal.enter("room-a", "alice")
    journal.enter("room-a", "bob")
    journal.leave("room-a", "alice")
    journal.leave("room-a", "bob")
    assert journal.agents_in_room("room-a") == []


# --------------------------------------------------------------------------
# JSONL rendering
# --------------------------------------------------------------------------


def test_to_jsonl_is_empty_for_an_empty_journal(journal):
    assert journal.to_jsonl() == ""


def test_to_jsonl_emits_one_json_object_per_event(journal):
    journal.record("ping", "room-a")
    journal.record("ping", "room-a")
    lines = journal.to_jsonl().split("\n")
    assert len(lines) == 2
    assert all(json.loads(line) for line in lines)


def test_to_jsonl_round_trips_an_event(journal):
    event = journal.message("room-a", "alice", "hello")
    assert json.loads(journal.to_jsonl()) == event


def test_to_jsonl_preserves_unicode(journal):
    journal.message("room-a", "alice", "caf\u00e9 \U0001f30d")
    assert json.loads(journal.to_jsonl())["content"] == "caf\u00e9 \U0001f30d"


# --------------------------------------------------------------------------
# File persistence
# --------------------------------------------------------------------------


def test_record_writes_one_line_per_event(journal_path):
    journal = RoomJournal(journal_path)
    journal.message("room-a", "alice", "first")
    journal.message("room-a", "alice", "second")
    lines = Path(journal_path).read_text().splitlines()
    assert len(lines) == 2
    assert json.loads(lines[0])["content"] == "first"
    assert json.loads(lines[1])["content"] == "second"


def test_journal_loads_existing_events_from_a_file(journal_path):
    RoomJournal(journal_path).message("room-a", "alice", "hello")
    reopened = RoomJournal(journal_path)
    assert reopened.stats["total"] == 1
    assert reopened.events_since(0.0)[0]["content"] == "hello"


def test_reopened_journal_keeps_agent_and_content(journal_path):
    RoomJournal(journal_path).message("room-a", "alice", "hello")
    reopened = RoomJournal(journal_path)
    event = reopened.events_since(0.0)[0]
    assert event["agent"] == "alice"
    assert event["content"] == "hello"
    assert event["type"] == "message"


def test_record_appends_to_an_existing_file(journal_path):
    RoomJournal(journal_path).message("room-a", "alice", "first")
    reopened = RoomJournal(journal_path)
    reopened.message("room-a", "alice", "second")
    lines = Path(journal_path).read_text().splitlines()
    assert len(lines) == 2
    assert json.loads(lines[1])["content"] == "second"


def test_journal_without_a_path_stores_events_in_memory(journal):
    journal.message("room-a", "alice", "hello")
    assert journal.path is None
    assert journal.stats["total"] == 1


def test_journal_with_a_path_creates_the_file_on_first_record(journal_path):
    journal = RoomJournal(journal_path)
    assert not Path(journal_path).exists()
    journal.message("room-a", "alice", "hello")
    assert Path(journal_path).exists()


def test_record_to_a_missing_directory_raises_oserror(tmp_path):
    journal = RoomJournal(str(tmp_path / "missing" / "journal.jsonl"))
    with pytest.raises(OSError):
        journal.message("room-a", "alice", "hello")


def test_corrupt_journal_file_raises_json_decode_error(tmp_path):
    path = tmp_path / "journal.jsonl"
    path.write_text("not json\n")
    with pytest.raises(json.JSONDecodeError):
        RoomJournal(str(path))


# --------------------------------------------------------------------------
# Compaction
# --------------------------------------------------------------------------


def test_compact_keeps_the_newest_events(journal):
    for index in range(5):
        journal.record("ping", "room-a", content=str(index))
    journal.compact(max_events=2)
    assert journal.stats["total"] == 2
    assert [event["content"] for event in journal.events_since(0.0)] == ["3", "4"]


def test_compact_is_a_noop_below_the_limit(journal):
    journal.record("ping", "room-a")
    journal.compact(max_events=10)
    assert journal.stats["total"] == 1


def test_compact_rewrites_the_file(journal_path):
    journal = RoomJournal(journal_path)
    for index in range(5):
        journal.record("ping", "room-a", content=str(index))
    journal.compact(max_events=2)
    lines = Path(journal_path).read_text().splitlines()
    assert len(lines) == 2
    assert json.loads(lines[0])["content"] == "3"


def test_compact_with_zero_max_events_discards_everything(journal):
    journal.record("ping", "room-a")
    journal.compact(max_events=0)
    assert journal.stats["total"] == 0
    assert journal.to_jsonl() == ""


def test_compact_with_a_negative_max_events_discards_everything(journal):
    for _ in range(3):
        journal.record("ping", "room-a")
    journal.compact(max_events=-1)
    assert journal.stats["total"] == 0


def test_compact_empties_the_file_when_discarding_everything(journal_path):
    journal = RoomJournal(journal_path)
    journal.record("ping", "room-a")
    journal.compact(max_events=0)
    assert Path(journal_path).read_text() == ""


# --------------------------------------------------------------------------
# Stats
# --------------------------------------------------------------------------


def test_stats_of_an_empty_journal(journal):
    assert journal.stats == {"total": 0, "rooms": 0, "last_ts": 0}


def test_stats_counts_distinct_rooms(journal):
    journal.enter("room-a", "alice")
    journal.enter("room-b", "bob")
    journal.enter("room-b", "carol")
    assert journal.stats["rooms"] == 2
    assert journal.stats["total"] == 3


def test_stats_reports_the_last_timestamp(journal):
    first = journal.record("ping", "room-a")
    last = journal.record("ping", "room-a")
    assert journal.stats["last_ts"] == last["timestamp"]
    assert last["timestamp"] > first["timestamp"]


# --------------------------------------------------------------------------
# RoomEvent
# --------------------------------------------------------------------------


def test_room_event_defaults():
    event = RoomEvent("enter", "room-a")
    assert event.agent == ""
    assert event.content == ""
    assert event.timestamp == 0.0


def test_room_event_compares_by_value():
    assert RoomEvent("enter", "room-a", "alice") == RoomEvent("enter", "room-a", "alice")
    assert RoomEvent("enter", "room-a", "alice") != RoomEvent("leave", "room-a", "alice")
