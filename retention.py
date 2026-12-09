"""Offline retention eligibility for a synthetic event stream. Nothing is deleted."""
import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import sys

def canonical(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()

def digest(obj):
    return hashlib.sha256(canonical(obj)).hexdigest()

def strict(pairs):
    d = {}
    for key, value in pairs:
        if key in d:
            raise ValueError("duplicate JSON key")
        d[key] = value
    return d

def load(path):
    return json.loads(Path(path).read_text(encoding="utf-8"), object_pairs_hook=strict)

def stamp(value):
    if not isinstance(value, str):
        raise ValueError("timestamp must be a string")
    t = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if t.tzinfo is None:
        raise ValueError("timestamp must include timezone")
    return t.astimezone(timezone.utc)

def word(value):
    if not isinstance(value, str) or not value or len(value) > 96:
        raise ValueError("identifier must be a nonempty string")
    return value

def replay(ledger, policy, as_of):
    cutoff = stamp(as_of)
    if not isinstance(ledger, list) or not isinstance(policy, list) or not policy:
        raise ValueError("expected an event array and a nonempty policy array")
    policies = {}
    for row in policy:
        if set(row) != {"region", "effective", "days"} or type(row["days"]) is not int or not 0 <= row["days"] <= 36500:
            raise ValueError("invalid policy row")
        region, when = word(row["region"]), stamp(row["effective"])
        rules = policies.setdefault(region, {})
        if when in rules:
            raise ValueError("duplicate policy version for region")
        rules[when] = row
    objects, previous, source_ids = {}, None, set()
    processed = []
    for e in ledger:
        if not isinstance(e, dict) or not {"id", "at", "record", "op"} <= e.keys():
            raise ValueError("invalid event envelope")
        now, eid, record, op = stamp(e["at"]), word(e["id"]), word(e["record"]), word(e["op"])
        if (previous is not None and now < previous) or eid in source_ids:
            raise ValueError("events must be ordered with unique IDs")
        previous = now
        source_ids.add(eid)
        extra = {"ingest": {"region"}, "hold": {"hold_id"}, "release": {"hold_id"}}.get(op)
        if extra is None or set(e) != {"id", "at", "record", "op"} | extra:
            raise ValueError("unsupported operation or fields")
        arg = word(e[next(iter(extra))])
        if now > cutoff:
            continue
        processed.append(e)
        if op == "ingest":
            if record in objects:
                raise ValueError("duplicate ingestion")
            objects[record] = {"started": now, "region": arg, "holds": {}, "evidence": [eid]}
        else:
            if record not in objects:
                raise ValueError("hold or release without ingestion")
            obj = objects[record]
            if op == "hold" and arg not in obj["holds"]:
                obj["holds"][arg] = eid
            elif op == "release" and arg in obj["holds"]:
                del obj["holds"][arg]
            else:
                raise ValueError("invalid hold transition")
            obj["evidence"].append(eid)
    decisions = []
    for record, obj in sorted(objects.items()):
        rules = policies.get(obj["region"], {})
        active = [date for date in rules if date <= cutoff]
        chosen = rules[max(active)] if active else None
        eligible = obj["started"] + timedelta(days=chosen["days"]) if chosen else None
        status = ("hold" if obj["holds"] else "unknown-policy" if eligible is None
                  else "eligible" if cutoff >= eligible else "keep")
        decisions.append({"record":record, "region":obj["region"], "status":status,
                          "eligible_at":eligible.isoformat() if eligible else None,
                          "policy":chosen, "active_holds":dict(sorted(obj["holds"].items())),
                          "source_event_ids":obj["evidence"]})
    report = {"schema":1, "as_of":cutoff.isoformat(), "events_digest":digest(processed),
              "policy_digest":digest(policy), "decisions":decisions}
    return {"report":report, "checkpoint":digest(report)}

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("events")
    p.add_argument("policy")
    p.add_argument("--as-of", required=True)
    p.add_argument("--verify-pin", help="expected digest from a separately trusted checkpoint")
    args = p.parse_args()
    try:
        result = replay(load(args.events), load(args.policy), args.as_of)
        if args.verify_pin is not None and args.verify_pin != result["checkpoint"]:
            print("Checkpoint mismatch", file=sys.stderr)
            return 1
        print(json.dumps(result, indent=2, sort_keys=True))
        return 0
    except (OSError, ValueError, AttributeError, KeyError, TypeError, OverflowError) as e:
        print(f"Invalid input: {e}", file=sys.stderr)
        return 2

if __name__ == "__main__":
    sys.exit(main())
