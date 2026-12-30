import os,sys
from pathlib import Path
os.umask(0o077)
root=Path.home()/'.hermes/scripts/tiroot-slp-v1'
os.chdir(root)
sys.path.insert(0,str(root))
from slp.live import tick
tick('--test' in sys.argv)
