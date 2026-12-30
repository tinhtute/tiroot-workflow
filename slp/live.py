import datetime as dt
import hashlib
import runpy
import sys
from pathlib import Path
from slp import monitor as m

root = Path(__file__).resolve().parent.parent
legacy = runpy.run_path(str(root/'tiroot-supervisor.py'))['main'].__globals__
legacy['PROJECTS'] = (*legacy['PROJECTS'], 'tiroot-workflow')


def observe(folder, now, preview=False):
    from slp.store import Store
    dbfile=folder/'slp.sqlite3'
    if not dbfile.is_file(): return []
    messages=[]
    with Store(dbfile) as db:
        for task in db.list_tasks():
            if not task.attempt: continue
            snapshot=db.snapshot(task.id)
            path=folder/'slp-monitor'/(hashlib.sha256(task.id.encode()).hexdigest()+'.json')
            state=m.load_state(path) if path.exists() else None
            at=dt.datetime.fromtimestamp(now,dt.timezone.utc).isoformat()
            frame=dict(seq=state.last_seq+1 if state else 1,at=at,tasks=[snapshot])
            result=m.apply_document(m.parse_document(dict(batch=task.id,frames=[frame])),state)
            if result.notifications:
                messages.append(f"• {task.id} · {task.state} · "+', '.join(sorted({n.kind for n in result.notifications})))
            if not preview: m.save_state(path,result.state)
    return messages


def tick(preview=False):
    g=legacy
    p=g['STATE_PATH']
    with g['exclusive_lock'](Path(str(p)+'.lock')) as acquired:
        if not acquired: return
        old=g['load_state'](p)
        now=dt.datetime.now(dt.timezone.utc).timestamp()
        data=g['collect'](g['PROJECTS_ROOT'],g['T3_BIN'])
        current,rows,batches,_=g['compute'](old,data,now,g['PROJECTS_ROOT'])
        try:
            events=observe(p.parent,now,preview)
        except Exception as exc:
            events=['⚠️ SQLite monitor: '+type(exc).__name__]
        if preview:
            rows=g['preview_rows'](current)
            batches=[]
        else:
            g['save_state'](p,current)
        out=g['render'](rows,batches,now,preview=preview)
        if events: print('🍑 **SLP · Tasks**',*events,sep='\n')
        if out: print(out.replace('Tiroot supervisor','Tiroot SLP'))

if __name__=='__main__': tick('--test' in sys.argv)