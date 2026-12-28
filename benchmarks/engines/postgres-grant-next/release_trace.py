"""Report visible stages in hosted outcome gaps from one trace and its worker claim journal."""
import csv
from datetime import datetime
from pathlib import Path
import sys

def gaps(path):
    def instant(value):
        return datetime.fromisoformat(value).timestamp()
    with Path(str(path) + ".trace.csv").open() as f:
        events = sorted((instant(ts), job, step, stage, write) for ts, job, step, stage, write in csv.reader(f))
    with Path(str(path) + ".claims.csv").open() as f:
        claims = {job.replace("-", ""): instant(ts) for job, ts in csv.reader(f)}
    outcomes = [(ts, job) for ts, job, step, stage, _ in events if (step, stage) == ("Outcome", "AfterCommit")]
    for (release, prev), (settle, job) in zip(outcomes, outcomes[1:]):
        if settle - release < .250:
            continue
        interval = [(ts, step, stage, write) for ts, _, step, stage, write in events if release <= ts <= settle]
        def earliest(matches):
            return next((round(1000*(ts-release), 2) for ts, *fields in interval if matches(*fields)), "")
        yield [prev, job, earliest(lambda s,m,w: (s,m) == ("Admit","BeforeBegin")),
               earliest(lambda s,m,w: w == "receipt"), round(1000*(claims[job]-release), 2),
               round(1000*(settle-release), 2)]

if __name__ == "__main__":
    writer = csv.writer(sys.stdout)
    writer.writerow(["released_invocation","next_completed_invocation","first_handler_ms","first_receipt_ms",
                     "next_completer_claim_ms","next_commit_ms"])
    writer.writerows(gaps(Path(sys.argv[1])))
