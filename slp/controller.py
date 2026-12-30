"""Read-only T3 handshake replay. No live task store or production actions."""
import hashlib
import json
import tempfile
from pathlib import Path
from . import t3
from .policy import Run, verdict
from .store import Store

ROOT = Path(__file__).resolve().parents[1]
THREAD = 'mcp:63ac9cd0-888f-4fa0-a914-4bd76e96cf73'
PROJECT = '9baeea73-2a17-4ccb-9af1-0a2508dfa3db'


def replay(row, detail, expected_run):
    thread = detail['thread']
    for item in (row, thread):
        if (item['projectId'], item['threadId'], item['latestRunId'], item['status'], item['waitingForInput']) != (PROJECT, THREAD, expected_run, 'completed', False):
            raise ValueError('unconfirmed thread or run')
    messages = detail['messages']
    if not messages or messages[-1] != dict(role='assistant', text='SLP_ACK_V1', runId=expected_run):
        raise ValueError('missing current acknowledgement')
    proof = json.dumps(messages[-1], sort_keys=True).encode()
    digest = hashlib.sha256(proof).hexdigest()
    key = 'PILOT-1'
    with tempfile.TemporaryDirectory() as tmp, Store(Path(tmp)/'pilot.db', evidence_root=tmp) as db:
        (Path(tmp)/'ack.json').write_bytes(proof)
        task = db.create_task(key, project='tiroot-workflow', goal='Verify T3 acknowledgement', scope='handshake', checks=['ack'])
        def lead():
            return dict(expected_revision=db.get(key).revision, actor='lead')
        db.plan(key, **lead())
        db.mark_ready(key, **lead())
        task = db.claim(key, 'pi', expected_revision=db.get(key).revision)
        a = db.prepare_assignment(key, **lead())
        db.bind_run(key, revision=a.revision, attempt=a.attempt, thread_id=THREAD, latest_run_id=expected_run, actor='lead')
        def peer():
            return dict(expected_revision=db.get(key).revision, actor='pi')
        db.set_build(key, digest, **peer())
        db.start_verification(key, **peer())
        expected = Run(PROJECT, THREAD, expected_run, a.revision, digest)
        actual = Run(thread['projectId'],thread['threadId'],messages[-1]['runId'],a.revision,hashlib.sha256((Path(tmp)/'ack.json').read_bytes()).hexdigest())
        if verdict(expected, actual, thread['status'], {'ack'}, {'ack':'PASS'}) != 'REVIEWING':
            raise ValueError('proof mismatch')
        db.record_check(key,'ack',verdict='pass',evidence='ack.json',build=digest,**peer())
        return db.submit_review(key, **peer()).to_dict()


if __name__ == '__main__':
    t3.preflight(ROOT)
    row = next(r for r in t3.list_threads(ROOT) if r['threadId']==THREAD)
    print(json.dumps(replay(row,t3.show_thread(THREAD,messages=2),'run:thread:mcp%3A63ac9cd0-888f-4fa0-a914-4bd76e96cf73:ordinal:2')))
