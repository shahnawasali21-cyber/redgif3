#!/usr/bin/env python3
"""Resumable RedGifs scraper with parallel hash-sharded download/upload workers.

Modes:
  normal       scrape + download/upload (legacy single worker)
  --prepare    scrape/list only; create shared workbook for matrix workers
  --worker     download/upload this worker's deterministic shard
  --merge      merge worker workbooks into prepared workbook and reconcile Mega
"""
import os, re, json, time, hashlib, sqlite3, subprocess, threading, sys
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests
from openpyxl import Workbook, load_workbook
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE

API = "https://api.redgifs.com/v2"
DATA_FILE = os.getenv("DATA_FILE", "redgif_data.xlsx")
DB_FILE = os.getenv("STATE_FILE", "redgif_state.sqlite")
DOWNLOAD_DIR = Path(os.getenv("DOWNLOAD_DIR", "downloads"))
MEGA_REMOTES = [x.strip().rstrip(":") for x in os.getenv("MEGA_REMOTES", "").split(",") if x.strip()]
MEGA_FOLDER = os.getenv("MEGA_FOLDER", "redgif").strip("/")
SEED = list(dict.fromkeys(x.strip().strip("/").rsplit("/",1)[-1].lstrip("@")
    for x in os.getenv("SEED","").split(",") if x.strip()))
MODE = os.getenv("MODE", "add").lower()
MAX_VIDEOS = max(0, int(os.getenv("MAX_VIDEOS", "0")))
DOWNLOAD_VIDEOS = os.getenv("DOWNLOAD_VIDEOS", "1") == "1"
DOWNLOAD_THUMBS = os.getenv("DOWNLOAD_THUMBS", "1") == "1"
WORKERS = min(20, max(1, int(os.getenv("DOWNLOAD_WORKERS", "8"))))
BATCH = max(1, int(os.getenv("BATCH", "20")))
RUN_MINUTES = float(os.getenv("RUN_MINUTES", "320"))
WORKER_INDEX = int(os.getenv("WORKER_INDEX", "0"))
WORKER_COUNT = max(1, int(os.getenv("WORKER_COUNT", "1")))
START = time.monotonic()
STOP = False
COLS = ["File Name","Caption","Hashtags","creator_path","video_id","mega_account","Status"]
CREATOR_COLS = ["username","status","videos","files_on_mega","first_added"]
rows, creators, url_cache = [], {}, {}
lock = threading.RLock()
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0 Safari/537.36"

def time_up():
    global STOP
    if time.monotonic()-START >= RUN_MINUTES*60: STOP=True
    return STOP

def output(k,v):
    p=os.getenv("GITHUB_OUTPUT")
    if p:
        with open(p,"a",encoding="utf-8") as f:f.write(f"{k}={v}\n")

def log(*a): print(*a,flush=True)

def db_init():
    with sqlite3.connect(DB_FILE) as c:
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("CREATE TABLE IF NOT EXISTS creators(username TEXT PRIMARY KEY,status TEXT,updated REAL)")
        c.execute("CREATE TABLE IF NOT EXISTS files(filename TEXT PRIMARY KEY,video_id TEXT,creator TEXT,state TEXT,remote TEXT,size INTEGER,updated REAL)")
        c.execute("CREATE TABLE IF NOT EXISTS videos(video_id TEXT PRIMARY KEY,creator TEXT,caption TEXT,hashtags TEXT)")

def db_file(name, state, remote=None, size=None):
    with sqlite3.connect(DB_FILE) as c:
        c.execute("""
            INSERT INTO files
                (filename, video_id, creator, state, remote, size, updated)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(filename) DO UPDATE SET
                state = excluded.state,
                remote = COALESCE(excluded.remote, files.remote),
                size = COALESCE(excluded.size, files.size),
                updated = excluded.updated
        """, (
            name,
            Path(name).stem.replace("-poster", ""),
            "",
            state,
            remote,
            size,
            time.time()
        ))

def db_creator(name,status):
    with sqlite3.connect(DB_FILE) as c:
        c.execute("INSERT INTO creators VALUES(?,?,?) ON CONFLICT(username) DO UPDATE SET status=excluded.status,updated=excluded.updated",
                  (name.lower(),status,time.time()))

def load_xlsx():
    if not Path(DATA_FILE).exists(): return
    b=load_workbook(DATA_FILE,read_only=True,data_only=True)
    if "Videos" in b.sheetnames:
        it=list(b["Videos"].iter_rows(values_only=True))
        if it:
            h=[str(x or "") for x in it[0]]
            for vals in it[1:]:
                d=dict(zip(h,[str(x or "") for x in vals]))
                if d.get("File Name"): rows.append({k:d.get(k,"") for k in COLS})
    if "Creators" in b.sheetnames:
        it=list(b["Creators"].iter_rows(values_only=True))
        if it:
            h=[str(x or "") for x in it[0]]
            for vals in it[1:]:
                d=dict(zip(h,[str(x or "") for x in vals]))
                if d.get("username"): creators[d["username"].lower()]=d
    b.close()

def save_xlsx():
    # File Name is the stable unique key; uploaded/verified status takes precedence.
    merged={}
    for r in rows:
        old=merged.get(r["File Name"])
        if old and old.get("mega_account") and not r.get("mega_account"): continue
        merged[r["File Name"]]=r
    rows[:]=list(merged.values())
    b=Workbook();w=b.active;w.title="Videos";w.append(COLS)
    for r in rows:
        w.append([ILLEGAL_CHARACTERS_RE.sub("",str(r.get(k,"")))[:32767] for k in COLS])
    w.freeze_panes="A2"
    c=b.create_sheet("Creators");c.append(CREATOR_COLS)
    for x in creators.values(): c.append([x.get(k,"") for k in CREATOR_COLS])
    c.freeze_panes="A2"
    tmp=DATA_FILE+".tmp";b.save(tmp);os.replace(tmp,DATA_FILE)

def add_creator(u):
    if u.lower() in creators:return
    creators[u.lower()]=dict(zip(CREATOR_COLS,[u,"queued","0","0",time.strftime("%Y-%m-%d")]))
    db_creator(u,"queued")

def session():
    s=requests.Session();s.headers.update({"User-Agent":UA,"Referer":"https://www.redgifs.com/","Origin":"https://www.redgifs.com"});return s

class RG:
    def __init__(self): self.s=session();self.token=None
    def auth(self):
        r=self.s.get(API+"/auth/temporary",timeout=30);r.raise_for_status();self.token=r.json()["token"]
    def get(self,path,**params):
        for i in range(8):
            if not self.token:self.auth()
            r=self.s.get(API+path,params=params,timeout=45,headers={"Authorization":"Bearer "+self.token})
            if r.status_code==401:self.token=None;continue
            if r.status_code==429:time.sleep(min(180,15*(i+1)));continue
            if r.status_code>=500:time.sleep(3*(i+1));continue
            r.raise_for_status();return r.json()
        raise RuntimeError("RedGifs API retries exhausted")

def list_creator(rg,u):
    found=[];seen=set()
    for order in ["recent","oldest","top","trending","best","latest"]:
        page=1;total=None
        while not time_up():
            d=rg.get(f"/users/{u}/search",page=page,count=80,order=order,type="g")
            gifs=d.get("gifs") or [];total=total or d.get("total")
            for g in gifs:
                gid=g.get("id")
                if gid and gid.lower() not in seen:
                    seen.add(gid.lower());found.append(g)
                    if g.get("urls"):url_cache[gid.lower()]=g["urls"]
            pages=d.get("pages") or 1
            if not gifs or page>=pages or page>=100 or (total and len(found)>=int(total)):break
            page+=1
        if order=="recent" and (not total or int(total)<=8000):break
    return found[:MAX_VIDEOS] if MAX_VIDEOS else found

def scrape():
    rg=RG()
    known={r["video_id"].lower() for r in rows if r.get("video_id")}
    for c in list(creators.values()):
        if c.get("status")!="queued" or time_up():continue
        u=c["username"]
        try: videos=list_creator(rg,u)
        except Exception as e:
            log("creator list failed; keep queued for retry",u,str(e)[:120]);continue
        for g in videos:
            gid=g.get("id")
            if not gid or gid.lower() in known:continue
            cap=(g.get("description") or g.get("title") or "").strip()
            tags=" ".join(sorted(set("#"+re.sub(r"\W+","",str(t).lower()) for t in (g.get("tags") or []) if t)))
            if DOWNLOAD_VIDEOS: rows.append(dict(zip(COLS,[gid+".mp4",cap,tags,"/users/"+u,gid,"","queued"])))
            if DOWNLOAD_THUMBS: rows.append(dict(zip(COLS,[gid+"-poster.jpg",cap,tags,"/users/"+u,gid,"","queued"])))
            with sqlite3.connect(DB_FILE) as db: db.execute("INSERT OR IGNORE INTO videos VALUES(?,?,?,?)",(gid.lower(),u.lower(),cap,tags))
            known.add(gid.lower())
        c["status"]="listed";db_creator(u,"listed");save_xlsx();log(u,"listed",len(videos),"videos")

def rclone(*args,timeout=300):
    try:return subprocess.run(["rclone",*args],capture_output=True,text=True,timeout=timeout)
    except subprocess.TimeoutExpired:return subprocess.CompletedProcess(args,124,"","rclone timeout")

def remote_size(remote,path):
    x=rclone("lsjson",f"{remote}:{path}")
    if x.returncode:return None
    try:
        d=json.loads(x.stdout)
        if isinstance(d,list) and d and not d[0].get("IsDir"):return int(d[0].get("Size",-1))
    except Exception:pass
    return None

def mega_scan():
    found={}
    for remote in MEGA_REMOTES:
        x=rclone("lsjson",f"{remote}:{MEGA_FOLDER}","-R",timeout=600)
        if x.returncode:log("Mega scan warning",remote,x.stderr[-100:]);continue
        try:
            for f in json.loads(x.stdout):
                if not f.get("IsDir"):found.setdefault(f["Name"],(remote,int(f.get("Size",-1))))
        except Exception as e:log("Mega scan parse",str(e)[:100])
    for r in rows:
        if r["File Name"] in found:
            remote,size=found[r["File Name"]];local=DOWNLOAD_DIR/r["File Name"]
            if not local.exists() or local.stat().st_size==size:
                r["mega_account"]=remote;r["Status"]="uploaded";db_file(r["File Name"],"uploaded",remote,size)

def shard(row):
    key=(row.get("video_id") or row["File Name"]).lower()
    return int(hashlib.sha256(key.encode()).hexdigest()[:8],16)%WORKER_COUNT

def download_one(row):
    dest=DOWNLOAD_DIR/row["File Name"];dest.parent.mkdir(parents=True,exist_ok=True)
    if dest.exists() and dest.stat().st_size>0:return True
    tmp=Path(str(dest)+".part");tmp.unlink(missing_ok=True)
    sess=session();urls=url_cache.get(row["video_id"].lower())
    for attempt in range(4):
        try:
            if not urls:
                g=RG().get("/gifs/"+row["video_id"].lower()).get("gif",{});urls=g.get("urls") or {}
            url=(urls.get("hd") or urls.get("sd")) if row["File Name"].lower().endswith(".mp4") else (urls.get("poster") or urls.get("thumbnail"))
            if not url:row["Status"]="missing_url";return False
            with sess.get(url,stream=True,timeout=(30,180)) as r:
                if r.status_code==429:time.sleep(25*(attempt+1));continue
                r.raise_for_status()
                with open(tmp,"wb") as f:
                    for chunk in r.iter_content(1024*1024):
                        if chunk:f.write(chunk)
            if tmp.stat().st_size<=0:raise RuntimeError("empty download")
            os.replace(tmp,dest);row["Status"]="downloaded";return True
        except Exception as e:
            log("download retry",row["File Name"],attempt+1,str(e)[:90]);tmp.unlink(missing_ok=True);urls=None;time.sleep(2**attempt)
    row["Status"]="download_failed";return False

def upload_one(path):
    size=path.stat().st_size
    for remote in MEGA_REMOTES:
        old=remote_size(remote,f"{MEGA_FOLDER}/{path.name}")
        if old==size:return remote,size
    # Round-robin stable choice; rclone Mega reports quota errors and next remote is tried.
    for remote in MEGA_REMOTES:
        x=rclone("copyto",str(path),f"{remote}:{MEGA_FOLDER}/{path.name}","--retries","3","--low-level-retries","6",timeout=1200)
        if x.returncode:
            log("upload failed; trying another remote",path.name,remote,x.stderr[-120:]);continue
        if remote_size(remote,f"{MEGA_FOLDER}/{path.name}")==size:return remote,size
        log("upload verify mismatch",path.name,remote)
    return None,None

def work():
    DOWNLOAD_DIR.mkdir(parents=True,exist_ok=True)
    todo=[r for r in rows if not r.get("mega_account") and r.get("Status") not in ("gone","not found")
          and ((DOWNLOAD_VIDEOS and r["File Name"].lower().endswith(".mp4")) or
               (DOWNLOAD_THUMBS and not r["File Name"].lower().endswith(".mp4")))]
    if WORKER_COUNT>1:todo=[r for r in todo if shard(r)==WORKER_INDEX]
    log("worker",WORKER_INDEX,"/",WORKER_COUNT,"pending shard",len(todo))
    for start in range(0,len(todo),BATCH):
        if time_up():break
        batch=todo[start:start+BATCH]
        with ThreadPoolExecutor(max_workers=min(WORKERS,len(batch) or 1)) as pool:
            fut={pool.submit(download_one,r):r for r in batch}
            for f in as_completed(fut):
                try:f.result()
                except Exception as e:log("download worker exception",str(e)[:100])
        for r in batch:
            p=DOWNLOAD_DIR/r["File Name"]
            if not p.is_file() or p.stat().st_size<=0 or r.get("mega_account"):continue
            remote,size=upload_one(p)
            if remote:
                r["mega_account"]=remote;r["Status"]="uploaded";db_file(r["File Name"],"uploaded",remote,size)
            else:r["Status"]="downloaded_upload_pending"
        save_xlsx()
        log("worker batch saved",start//BATCH+1)

def merge_workers(paths):
    # Preserve prepared rows and only accept worker upload records after exact Mega verification.
    base={r["File Name"]:r for r in rows}
    for p in paths:
        if not Path(p).exists():continue
        try:
            b=load_workbook(p,read_only=True,data_only=True);tab=list(b["Videos"].iter_rows(values_only=True));b.close()
            if not tab:continue
            h=[str(x or "") for x in tab[0]]
            for vals in tab[1:]:
                d=dict(zip(h,[str(x or "") for x in vals]));name=d.get("File Name","")
                if not name:continue
                old=base.get(name)
                if old is None:old={k:d.get(k,"") for k in COLS};base[name]=old
                if d.get("mega_account") and d.get("Status")=="uploaded":
                    old["mega_account"]=d["mega_account"];old["Status"]="uploaded"
        except Exception as e:log("merge skipped",p,str(e)[:100])
    rows[:]=list(base.values());mega_scan();save_xlsx()

def main():
    db_init();load_xlsx()
    for u in SEED:add_creator(u)
    save_xlsx()
    if "--merge" in sys.argv:
        merge_workers(sys.argv[sys.argv.index("--merge")+1:]);return
    if "--prepare" in sys.argv:
        scrape();mega_scan();save_xlsx();output("pending",str(sum(not r.get("mega_account") for r in rows)));return
    if "--worker" in sys.argv:
        mega_scan();work();mega_scan();save_xlsx()
    else:
        scrape();mega_scan();work();mega_scan();save_xlsx()
    pending_count=sum(not r.get("mega_account") and r.get("Status") not in ("gone","not found") for r in rows)
    queued=sum(c.get("status")=="queued" for c in creators.values())
    # Continue on timeout too; final workflow controls bounded crash recovery separately.
    output("continue","true" if pending_count or queued else "false")
    output("pending",str(pending_count))

if __name__=="__main__":main()
