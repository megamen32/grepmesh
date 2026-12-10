import collections, sqlite3, os, pathlib, time, sys, json, stat
sys.path.insert(0, '/home/roomhacker/agents-projects/grepmesh/scripts/cloud_index')
from scan_tree import SKIP_TOP_DIRS, SKIP_DIRS, BACKUP_DIR_PREFIXES, FORMATS, SPECIAL_NAMES, SECRET_NAME_RE, SECRET_NAMES
db='/home/roomhacker/.cache/grepmesh/server-100-65415a79c0e91f4b.sqlite3'
c=sqlite3.connect('file:'+db+'?mode=ro',uri=True,timeout=3)
c.execute('PRAGMA cache_size=-1024')
roots=['/home/roomhacker/agents-projects/omniroute-zcode','/home/roomhacker/agents-projects/.worktrees','/home/roomhacker/PycharmProjects/video_watching','/home/roomhacker/PycharmProjects/TelegramAuto']
for root in roots:
    started=time.monotonic()
    counters=collections.Counter()
    for (p,) in c.execute('SELECT path FROM grepmesh_document_rows WHERE path >= ? AND path < ? ORDER BY path',(root+'/',root+'0')):
        rel=p[len(root)+1:].split('/')
        if rel:
            counters[rel[0]]+=1
    print(json.dumps({'root':root,'old_index_records':sum(counters.values()),'indexed_top_dirs':counters.most_common(18),'read_seconds':round(time.monotonic()-started,2)},ensure_ascii=False),flush=True)
    if not os.path.isdir(root):continue
    sc=collections.defaultdict(lambda:[0,0])
    started=time.monotonic()
    for cur,dirs,files in os.walk(root,topdown=True,followlinks=False):
        dirs[:]=[x for x in dirs if x not in SKIP_DIRS and x not in SKIP_TOP_DIRS and not x.startswith(BACKUP_DIR_PREFIXES) and not (pathlib.Path(cur)/x).is_symlink()]
        for file in files:
            if SECRET_NAME_RE.match(file) or file in SECRET_NAMES:continue
            path=pathlib.Path(cur)/file
            if path.suffix.lower() not in FORMATS and file not in SPECIAL_NAMES:continue
            try:
                s=os.stat(path,follow_symlinks=False)
                if not stat.S_ISREG(s.st_mode) or s.st_size>1048576:continue
            except OSError:continue
            rel=path.relative_to(root).parts
            top=rel[0] if len(rel)>1 else '<root>'
            sc[top][0]+=1;sc[top][1]+=s.st_size
    print(json.dumps({'root':root,'current_eligible_files':sum(x[0] for x in sc.values()),'current_eligible_mib':round(sum(x[1] for x in sc.values())/1048576,2),'top_current_dirs':[{'dir':k,'files':n,'mib':round(s/1048576,2)} for k,(n,s) in sorted(sc.items(),key=lambda z:z[1][1],reverse=True)[:15]],'scan_seconds':round(time.monotonic()-started,2)},ensure_ascii=False),flush=True)
