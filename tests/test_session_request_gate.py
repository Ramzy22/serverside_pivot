import threading

import pytest

from pivot_engine.runtime import SessionRequestGate


def test_viewport_sequence_rejects_stale_window_in_same_epoch():
    gate = SessionRequestGate()
    session = "s-1"

    assert gate.register_request(session, state_epoch=1, window_seq=10, abort_generation=1, intent="viewport")
    assert not gate.register_request(session, state_epoch=1, window_seq=10, abort_generation=1, intent="viewport")
    assert not gate.register_request(session, state_epoch=1, window_seq=9, abort_generation=1, intent="viewport")
    assert gate.register_request(session, state_epoch=1, window_seq=11, abort_generation=1, intent="viewport")


def test_new_epoch_supersedes_old_epoch():
    gate = SessionRequestGate()
    session = "s-2"

    assert gate.register_request(session, state_epoch=2, window_seq=5, abort_generation=1, intent="viewport")
    assert gate.response_is_current(session, state_epoch=2, window_seq=5, abort_generation=1, intent="viewport")

    assert gate.register_request(session, state_epoch=3, window_seq=1, abort_generation=2, intent="structural")
    assert not gate.response_is_current(session, state_epoch=2, window_seq=5, abort_generation=1, intent="viewport")
    assert gate.response_is_current(session, state_epoch=3, window_seq=1, abort_generation=2, intent="structural")


def test_abort_generation_rejects_older_requests():
    gate = SessionRequestGate()
    session = "s-3"

    assert gate.register_request(session, state_epoch=4, window_seq=2, abort_generation=4, intent="viewport")
    assert not gate.register_request(session, state_epoch=4, window_seq=3, abort_generation=3, intent="viewport")
    assert not gate.response_is_current(session, state_epoch=4, window_seq=2, abort_generation=3, intent="viewport")
    assert gate.response_is_current(session, state_epoch=4, window_seq=2, abort_generation=4, intent="viewport")


def test_structural_not_rejected_when_viewport_seq_advances_same_epoch():
    gate = SessionRequestGate()
    session = "s-4"

    assert gate.register_request(session, state_epoch=1, window_seq=10, abort_generation=1, intent="viewport")
    assert gate.register_request(session, state_epoch=1, window_seq=11, abort_generation=1, intent="viewport")
    assert gate.register_request(session, state_epoch=1, window_seq=10, abort_generation=1, intent="structural")
    assert gate.response_is_current(session, state_epoch=1, window_seq=10, abort_generation=1, intent="structural")


def test_client_instance_isolation_prevents_cross_mount_stale_poisoning():
    gate = SessionRequestGate()
    session = "s-5"

    assert gate.register_request(
        session, state_epoch=10, window_seq=100, abort_generation=10, intent="viewport", client_instance="old"
    )
    assert gate.register_request(
        session, state_epoch=1, window_seq=1, abort_generation=1, intent="structural", client_instance="new"
    )
    assert gate.response_is_current(
        session, state_epoch=1, window_seq=1, abort_generation=1, intent="structural", client_instance="new"
    )


def test_concurrent_registration_never_regresses_accepted_window_sequence():
    gate = SessionRequestGate()
    barrier = threading.Barrier(64)
    accepted = []
    accepted_lock = threading.Lock()

    def register(sequence):
        barrier.wait()
        result = gate.register_request(
            "concurrent",
            state_epoch=1,
            window_seq=sequence,
            abort_generation=0,
            intent="viewport",
        )
        with accepted_lock:
            accepted.append((sequence, result))

    threads = [threading.Thread(target=register, args=(sequence,)) for sequence in range(1, 65)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    highest_accepted = max(sequence for sequence, result in accepted if result)
    assert gate._read_state("concurrent")["window_seq"] == highest_accepted


@pytest.mark.parametrize("redis", [False, True])
@pytest.mark.parametrize("first,second", [("chart", "viewport"), ("viewport", "chart")])
@pytest.mark.parametrize("initial", [0, 1])
def test_first_request_of_epoch_does_not_consume_other_lane(redis, first, second, initial):
    gate = SessionRequestGate()
    gate._runtime_state = None
    gate._redis = None
    if redis:
        pytest.importorskip("lupa")
        gate._redis = pytest.importorskip("fakeredis").FakeRedis(decode_responses=True)

    assert gate.register_request("zero", 0, initial, 0, first)
    assert gate.response_is_current("zero", 0, initial, 0, first)
    assert not gate.register_request("zero", 0, initial, 0, first)
    assert gate.register_request("lanes", 1, 200, 0, second)
    assert gate.register_request("lanes", 2, 10, 0, first)
    assert gate.register_request("lanes", 2, initial, 0, second)
    for lane, seq in [(first, 10), (second, initial)]:
        assert gate.response_is_current("lanes", 2, seq, 0, lane)
        assert not gate.register_request("lanes", 2, seq, 0, lane)
        assert not gate.register_request("lanes", 1, 201, 0, lane)
    assert gate.register_request("lanes", 3, 1, 1, "structural")
    assert not gate.response_is_current("lanes", 2, 10, 0, first)
    assert not gate.response_is_current("lanes", 2, initial, 0, second)
