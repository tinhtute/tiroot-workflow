import unittest
from slp.controller import replay, PROJECT, THREAD

class Pilot(unittest.TestCase):
    def test_replay(self):
        r=dict(projectId=PROJECT,threadId=THREAD,latestRunId='run:1',status='completed',waitingForInput=False)
        m=dict(role='assistant',text='SLP_ACK_V1',runId='run:1')
        def check(row=r,msg=m):
            return replay(r,dict(thread=row,messages=[msg]),'run:1')
        self.assertEqual(check()['state'],'REVIEWING')
        for row in (dict(r,latestRunId='run:2'),dict(r,waitingForInput=True),dict(r,projectId='other')):
            with self.assertRaises(ValueError): check(row)
        with self.assertRaises(ValueError): check(msg=dict(m,role='user'))
        with self.assertRaises(ValueError): check(msg=dict(m,runId='run:0'))
