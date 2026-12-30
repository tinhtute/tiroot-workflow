import tempfile,time,unittest
from pathlib import Path
from slp.live import observe
from slp.store import Store

class Live(unittest.TestCase):
    def test_block(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)
            now=time.time()
            with Store(p/'slp.sqlite3') as db:
                t=db.create_task('DEMO-1',project='demo',goal='demo',scope='demo',checks=['ack'])
                observe(p,now)
                db.hold(t.id,'BLOCKED',reason='missing evidence',expected_revision=t.revision,actor='lead')
            self.assertIn('BLOCKED',str(observe(p,now+10,True)))
            self.assertIn('BLOCKED',str(observe(p,now+10)))
            self.assertEqual(observe(p,now+20),[])
