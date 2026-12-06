"""Compare the v18 per-reservation turn with one persistent turn per (pool, tenant, key).
This is a finite model of turn ordering under the existing monotonic position sequence.
It does not execute PostgreSQL, simulate MVCC or model a dispatcher's cancellation protocol.
"""
import random


def exercise(seed, steps):
    rng = random.Random(seed)
    position = 0
    pending = {}  # reservation position -> (group, v18 turn)
    group_turn = {}
    operations = {"reserve": 0, "grant": 0, "delete": 0, "gap": 0, "rollback": 0}
    comparisons = 0
    for _ in range(steps):
        rollback = rng.randrange(8) == 0
        if rollback:
            old_pending, old_turns = pending.copy(), group_turn.copy()
        op = rng.randrange(10)
        if not pending or op < 5:
            group = (rng.randrange(2), rng.randrange(3), rng.randrange(8))
            position += 1
            pending[position] = (group, 0)
            operations["reserve"] += 1
        elif op < 8:
            job = rng.choice(list(pending))
            group, _ = pending.pop(job)
            position += 1
            for job, (other, _) in list(pending.items()):
                if other == group:
                    pending[job] = (group, position)
            group_turn[group] = position
            operations["grant"] += 1
        elif op == 8:
            del pending[rng.choice(list(pending))]
            operations["delete"] += 1
        else:
            position += rng.randrange(1, 9)
            operations["gap"] += 1
        if rollback:
            operations["rollback"] += 1
            pending, group_turn = old_pending, old_turns
        for arrival, (group, old_turn) in pending.items():
            old_score = max(arrival, old_turn)
            new_score = max(arrival, group_turn.get(group, 0))
            assert old_score == new_score, (seed, arrival, group, old_score, new_score)
            comparisons += 1
    return comparisons, operations


if __name__ == "__main__":
    checked = 0
    operations = {}
    for seed in range(12):
        count, counts = exercise(seed, 500)
        checked += count
        for name, total in counts.items():
            operations[name] = operations.get(name, 0) + total
    print("operations:", operations, "per-reservation comparisons:", checked)
