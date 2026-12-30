"""SLP pilot: pure decisions only. No dispatch or external writes."""
from dataclasses import dataclass

@dataclass(frozen=True)
class Route:
    mode: str
    roles: tuple[str, ...]
    skills: tuple[str, ...]
    human_gate: bool


def route(level: str) -> Route:
    if level not in ('S0','S1','S2','S3','S4'):
        raise ValueError('explicit S0..S4 required')
    roles = ('supervisor',)
    skills = ('how',)
    if level >= 'S1':
        roles += ('implementer', 'qa')
        skills += ('principle-prove-it-works',)
    if level >= 'S2':
        roles += ('lead', 'independent-reviewer')
        skills = ('how','architect',*skills[1:])
    if level >= 'S3':
        roles += ('affected-owners',)
        skills += ('blast-radius','interrogate')
    return Route(level, roles, tuple('pstack:'+s for s in skills), level == 'S4')


@dataclass(frozen=True)
class Run:
    project: str
    thread: str
    run: str
    revision: int
    build: str


def verdict(expected: Run, observed: Run, status: str, required: set[str],
            verified: dict[str,str], *, waiting=False, challenge=False) -> str:
    """Only consume independently verified findings, never raw peer claims."""
    if not expected.project or not expected.thread or not expected.run or expected != observed:
        return 'RECONCILE'
    if waiting:
        return 'WAITING'
    if challenge:
        return 'ESCALATED'
    if status in ('starting','queued','running'):
        return 'IMPLEMENTING'
    if status in ('failed','error'):
        return 'FAILED'
    if status != 'completed':
        return 'RECONCILE'
    if not expected.build or expected.revision < 1 or not required:
        return 'VERIFYING'
    if 'FAIL' in verified.values():
        return 'REWORK'
    if 'BLOCKED' in verified.values():
        return 'BLOCKED'
    if required != verified.keys() or any(v != 'PASS' for v in verified.values()):
        return 'VERIFYING'
    return 'REVIEWING'
