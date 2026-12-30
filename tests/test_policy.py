import unittest
from dataclasses import replace
from slp.policy import Run, route, verdict

class Decisions(unittest.TestCase):
    def test_scope(self):
        self.assertTrue(route('S4').human_gate)
        self.assertIn('independent-reviewer',route('S2').roles)
        self.assertNotIn('implementer',route('S0').roles)
        with self.assertRaises(ValueError): route('S5')

    def test_handoff(self):
        r=Run('pilot','thread','run',1,'build')
        def check(data, actual=r, **flags):
            return verdict(r, actual, 'completed', {'ui','api'},data,**flags)
        ok={'ui':'PASS','api':'PASS'}
        self.assertEqual(check(ok),'REVIEWING')
        self.assertEqual(check(ok,challenge=True),'ESCALATED')
        self.assertEqual(check(ok,waiting=True),'WAITING')
        self.assertEqual(check({'ui':'PASS'}),'VERIFYING')
        self.assertEqual(check(dict(ok,ui='BLOCKED')),'BLOCKED')
        self.assertEqual(check(dict(ok,ui='FAIL')),'REWORK')
        for field in ('project','thread','run','revision','build'):
            self.assertEqual(check(ok,replace(r,**{field:2})),'RECONCILE')
