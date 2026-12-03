#!/usr/bin/env python3
"""Report whether the independent catalog holds a fresh and retained recovery point."""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

from writer_control import GateError, demand, identity, json_command, lsn_value, profile_from


def utc(value):
    try:
        parsed = datetime.fromisoformat(value)
        demand(parsed.utcoffset() is not None and parsed.utcoffset().total_seconds() == 0,
               "Recovery evidence timestamps must be UTC")
        return parsed
    except (TypeError, ValueError):
        raise GateError("Recovery evidence timestamp is invalid") from None


def latest_point(profile, timeline, max_age, min_remaining):
    demand(type(max_age) is int and max_age > 0 and type(min_remaining) is int and min_remaining > 0,
           "Approved positive age and retention limits are required")
    demand(type(timeline) is int and timeline > 0, "An authoritative positive timeline is required")
    command = [*profile["controller"], "observe-catalog"]
    witness = json_command(command, "Independent catalog observation", input_data=json.dumps({
        "installation": profile["installation"], "system_identifier": profile["system_identifier"], "timeline": timeline}))
    demand(witness.get("installation") == profile["installation"]
           and witness.get("system_identifier") == profile["system_identifier"]
           and type(witness.get("timeline")) is int and witness["timeline"] == timeline
           and witness.get("independent") is True and witness.get("archive_continuous") is True
           and witness.get("inventory_verified") is True and identity(witness.get("backup_id")),
           "The independent catalog has no matching verified recovery point")
    observed_at = datetime.now(timezone.utc)
    point_age = (observed_at - utc(witness.get("recorded_at"))).total_seconds()
    remaining = (utc(witness.get("retained_through")) - observed_at).total_seconds()
    demand(0 <= point_age <= max_age, "The jointly recoverable point is outside the approved freshness objective")
    demand(remaining >= min_remaining, "The verified backup, WAL, object and key retention ends too soon")
    lsn_value(witness.get("lsn"))
    return {"backup_id": witness["backup_id"], "timeline": witness["timeline"], "lsn": witness["lsn"],
            "point_age_seconds": round(point_age, 3), "retention_remaining_seconds": round(remaining, 3)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", type=Path, required=True)
    parser.add_argument("--timeline", type=int, required=True)
    parser.add_argument("--max-point-age-seconds", type=int, required=True)
    parser.add_argument("--min-retention-remaining-seconds", type=int, required=True)
    args = parser.parse_args()
    try:
        print(json.dumps(latest_point(profile_from(args.profile), args.timeline, args.max_point_age_seconds,
                                      args.min_retention_remaining_seconds)))
    except GateError as error:
        print(str(error), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
