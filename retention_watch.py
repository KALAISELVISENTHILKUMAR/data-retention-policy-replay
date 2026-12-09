"""Continuously re-evaluate retention eligibility as real local input files change."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import os
import sys
import tempfile
import time

from retention import replay, strict

def safe_paths(events, policy, output):
    a, b, c = (Path(x).expanduser().resolve() for x in (events, policy, output))
    if len({a,b,c}) != 3 or not c.parent.is_dir():
        raise ValueError("input files and a writable output location must be distinct")
    return a,b,c

def read_bounded(path, max_size=4_000_000):
    with path.open("rb") as f:
        data=f.read(max_size+1)
    if len(data)>max_size:
        raise ValueError("input exceeds 4 MB")
    return json.loads(data.decode("utf-8"),object_pairs_hook=strict)

def publish(path, obj):
    with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".retention-", delete=False, mode="w",encoding="utf-8") as f:
        tmp=Path(f.name)
        try:
            json.dump(obj,f,indent=2,sort_keys=True); f.write("\n"); f.flush(); os.fsync(f.fileno())
        except BaseException:
            tmp.unlink(missing_ok=True); raise
    try:
        os.replace(tmp,path)
    finally:
        tmp.unlink(missing_ok=True)

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("events")
    p.add_argument("policy")
    p.add_argument("output")
    p.add_argument("--poll",type=float,default=1.0)
    p.add_argument("--once",action="store_true")
    a=p.parse_args()
    if not 0.05<=a.poll<=60:
        p.error("--poll must be 0.05 through 60 seconds")
    try:
        paths=safe_paths(a.events,a.policy,a.output)
    except (OSError,ValueError) as e:
        p.error(str(e))
    signature=None
    prior_error=None
    while True:
        try:
            events,policy,out=paths
            as_of=datetime.now(timezone.utc).isoformat()
            result=replay(read_bounded(events),read_bounded(policy),as_of)
            report=result["report"]
            current=(report["events_digest"],report["policy_digest"],report["decisions"])
            if current!=signature:
                publish(out,result)
                signature=current
                print(json.dumps({"status":"published","as_of":as_of,"decisions":len(report["decisions"])}),flush=True)
            prior_error=None
            if a.once: return 0
        except (OSError, ValueError, AttributeError, KeyError, TypeError, OverflowError) as e:
            issue=type(e).__name__
            if issue!=prior_error:
                print(json.dumps({"status":"invalid-or-unavailable-input","kind":issue}),file=sys.stderr,flush=True)
            prior_error=issue
            if a.once: return 2
        try:
            time.sleep(a.poll)
        except KeyboardInterrupt:
            return 0
if __name__=="__main__": sys.exit(main())
