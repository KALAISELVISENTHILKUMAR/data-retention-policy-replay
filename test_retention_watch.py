import json,pathlib,subprocess,sys,tempfile,time,unittest
ROOT=pathlib.Path(__file__).parent

class WatchTest(unittest.TestCase):
    def test_live_updates_and_torn_snapshot(self):
        with tempfile.TemporaryDirectory() as d:
            p=pathlib.Path(d)
            ev,policy,out=[p/n for n in ('events.json','policy.json','report.json')]
            ev.write_text('[]'); policy.write_bytes((ROOT/'policy.json').read_bytes())
            proc=subprocess.Popen([sys.executable,str(ROOT/'retention_watch.py'),str(ev),str(policy),str(out),'--poll','0.05'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
            def awaiting(cond):
                end=time.monotonic()+4
                while time.monotonic()<end:
                    try:
                        r=json.loads(out.read_text())
                        if cond(r["report"]["decisions"]): return r
                    except (OSError,ValueError,KeyError):
                        pass
                    time.sleep(.02)
                self.fail("watcher never published expected event state")
            try:
                awaiting(lambda decisions:decisions==[])
                ev.write_bytes((ROOT/"events.json").read_bytes())
                awaiting(lambda decisions:any(x["record"]=="record-B" and x["status"]=="hold" for x in decisions))
                last=out.read_bytes()
                ev.write_text("[{")
                time.sleep(.16)
                self.assertEqual(last,out.read_bytes())
                events=json.loads((ROOT/"events.json").read_text())
                events.append({"id":"e8","at":"2026-02-04T00:00:00Z","record":"record-B","op":"release","hold_id":"hold-02"})
                ev.write_text(json.dumps(events))
                awaiting(lambda decisions:any(x["record"]=="record-B" and x["status"]!="hold" for x in decisions))
            finally:
                proc.terminate(); proc.wait(timeout=4)

    def test_same_output_cannot_overwrite_input(self):
        r=subprocess.run([sys.executable,str(ROOT/"retention_watch.py"),str(ROOT/"events.json"),str(ROOT/"policy.json"),str(ROOT/"events.json"),"--once"],capture_output=True)
        self.assertEqual(r.returncode,2)
if __name__=="__main__": unittest.main()
