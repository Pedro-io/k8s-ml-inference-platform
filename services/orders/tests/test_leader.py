"""Tests of the lock with a lease (leader.py), against an in-memory Redis
(fakeredis) that runs the same Lua scripts as the real one."""

import asyncio
import time

import fakeredis
import pytest
import redis.asyncio as redis

from leader import LeaseLock, StaleLeader, run_as_leader


class FakeClock:
    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


def run(coro):
    return asyncio.run(coro)


def make_lock(server, holder, clock=None, lease=15):
    client = fakeredis.FakeAsyncRedis(server=server)
    return LeaseLock(client, "aggregator", holder, lease, clock=clock or FakeClock())


@pytest.fixture
def server():
    return fakeredis.FakeServer()


# ---- the lock ---------------------------------------------------------------------

def test_only_one_replica_gets_the_lock(server):
    a, b = make_lock(server, "orders-a"), make_lock(server, "orders-b")

    async def go():
        return await a.acquire(), await b.acquire()

    assert run(go()) == (True, False)
    assert a.held and not b.held


def test_only_the_holder_can_renew_or_release(server):
    a, b = make_lock(server, "orders-a"), make_lock(server, "orders-b")

    async def go():
        await a.acquire()
        b._token = "orders-b:forged"  # b believes it holds the lock
        assert not await b.renew()
        await b.release()  # must not delete a's lock
        assert await a.renew()
        assert not await b.acquire()

    run(go())


def test_after_the_lease_expires_another_replica_takes_over_with_a_higher_token(server):
    a, b = make_lock(server, "orders-a"), make_lock(server, "orders-b")

    async def go():
        await a.acquire()
        first = a.fence
        await fakeredis.FakeAsyncRedis(server=server).delete("lock:aggregator")  # lease expired
        assert await b.acquire()
        assert b.fence > first
        assert not await a.renew()  # the old leader finds out it lost the lock
        assert not a.held

    run(go())


def test_release_hands_over_at_once(server):
    a, b = make_lock(server, "orders-a"), make_lock(server, "orders-b")

    async def go():
        await a.acquire()
        await a.release()
        return await b.acquire()

    assert run(go())


def test_fencing_token_keeps_growing_if_redis_loses_the_counter(server):
    a, b = make_lock(server, "orders-a"), make_lock(server, "orders-b")

    async def go():
        await a.acquire()
        first = a.fence
        await a.release()
        await fakeredis.FakeAsyncRedis(server=server).flushall()  # Redis restarted, no disk
        await b.acquire()
        assert b.fence > first

    run(go())


def test_holder_stops_trusting_the_lease_before_it_can_expire(server):
    clock = FakeClock()
    a = make_lock(server, "orders-a", clock=clock, lease=15)
    run(a.acquire())
    clock.now += 13.9
    assert a.held
    clock.now += 0.2  # 14.1 s: past lease minus the 1 s safety margin
    assert not a.held


# ---- the leader loop --------------------------------------------------------------

def test_only_one_replica_runs_the_job_and_another_takes_over(server):
    runs = []

    def job_for(name):
        async def job(fence):
            runs.append((name, fence))
        return job

    async def go():
        a = make_lock(server, "orders-a", clock=time.monotonic)
        b = make_lock(server, "orders-b", clock=time.monotonic)
        task_a = asyncio.create_task(run_as_leader(a, job_for("a"), 0.02, 0.01))
        await asyncio.sleep(0.005)
        task_b = asyncio.create_task(run_as_leader(b, job_for("b"), 0.02, 0.01))
        await asyncio.sleep(0.2)
        assert {name for name, _ in runs} == {"a"}
        # The leader stops (pod deleted) and releases the lock.
        task_a.cancel()
        await asyncio.gather(task_a, return_exceptions=True)
        await a.release()
        await asyncio.sleep(0.2)
        task_b.cancel()
        await asyncio.gather(task_b, return_exceptions=True)
        return a, b

    a, b = run(go())
    names = [name for name, _ in runs]
    assert names[-1] == "b"
    assert names == sorted(names)  # all of a's runs, then all of b's: never interleaved
    fences = {name: {fence for n, fence in runs if n == name} for name in "ab"}
    assert max(fences["a"]) < min(fences["b"])


def test_stale_leader_steps_down(server):
    async def go():
        lock = make_lock(server, "orders-a", clock=time.monotonic)
        calls = []

        async def job(fence):
            calls.append(fence)
            raise StaleLeader(fence)

        task = asyncio.create_task(run_as_leader(lock, job, 10, 0.01))
        await asyncio.sleep(0.005)
        held_after_stale = lock.held
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        return calls, held_after_stale

    calls, held = run(go())
    assert len(calls) == 1
    assert not held


class BrokenRedis:
    async def eval(self, *args):
        raise redis.ConnectionError("redis down")


def test_without_redis_nobody_leads():
    async def go():
        lock = LeaseLock(BrokenRedis(), "aggregator", "orders-a", 15)
        calls = []

        async def job(fence):
            calls.append(fence)

        task = asyncio.create_task(run_as_leader(lock, job, 0.01, 0.01))
        await asyncio.sleep(0.05)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        return calls

    assert run(go()) == []
