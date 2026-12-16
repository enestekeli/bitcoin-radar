"""Append-only, per-run empirical trial journal. Integrity, not authentication."""
from dataclasses import asdict
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import sys
import time
import uuid

VERSION = 1
MAX_LINE = 4 * 1024**2
MAX_FILE = 64 * 1024**2
ZERO = "0" * 64


def canonical(value):
    return json.dumps(value,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False).encode("ascii")


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def file_digest(path):
    h=hashlib.sha256()
    with Path(path).open("rb") as f:
        for chunk in iter(lambda:f.read(1024**2),b""):
            h.update(chunk)
    return h.hexdigest()


def rows_digest(rows):
    h=hashlib.sha256()
    for row in rows:
        h.update(canonical(row)+b"\n")
    return h.hexdigest()


def code_identity():
    root=Path(__file__).resolve().parents[1]
    inputs={str(p.relative_to(root)).replace(os.sep,"/"):file_digest(p)
            for p in sorted(root.rglob("*.py")) if p.is_file()}
    return dict(package_sha256=digest(inputs),source_files=len(inputs),
                python=sys.version,platform=platform.platform(),
                ci_commit_claim=os.environ.get("GITHUB_SHA"),
                ci_run_claim=os.environ.get("GITHUB_RUN_ID"))


def require(ok,message):
    if not ok:
        raise ValueError(message)


def is_hash(s):
    return type(s) is str and re.fullmatch("[0-9a-f]{64}",s) is not None


class State:
    def __init__(self):
        self.started=False
        self.ended=False
        self.expected=None
        self.dataset=False
        self.dataset_mode="shared"
        self.trial_datasets=set()
        self.success=False
        self.trials={}
        self.result=None

    def apply(self,kind,p):
        require(type(p) is dict and not self.ended,"invalid payload or event after terminal")
        if kind=="run_started":
            require(not self.started and type(p.get("expected_trials")) is int and 1<=p["expected_trials"]<=100000,"invalid run start")
            require(p.get("scope")=="development_only" and p.get("holdout_read") is False,"unsupported scope")
            require(is_hash(p.get("protocol_sha256")) and is_hash(p.get("code",{}).get("package_sha256")),"missing identities")
            self.dataset_mode=p.get("dataset_mode","shared")
            require(self.dataset_mode in ("shared","per_trial"),"unknown dataset mode")
            self.started=True
            self.expected=p["expected_trials"]
            return
        require(self.started,"missing run start")
        if kind=="dataset":
            require(self.dataset_mode=="shared" and not self.dataset and not self.trials,"invalid dataset order")
            self.check_dataset(p)
            require(type(p.get("row_count")) is int and p["row_count"]>0,"empty dataset")
            self.dataset=True
        elif kind=="trial_dataset":
            key=p.get("trial_id")
            require(self.dataset_mode=="per_trial" and is_hash(key) and self.trials.get(key)=="started" and key not in self.trial_datasets,"invalid trial dataset order")
            self.check_dataset(p)
            self.trial_datasets.add(key)
        elif kind=="trial_started":
            key=p.get("trial_id")
            require((self.dataset or self.dataset_mode=="per_trial") and is_hash(key) and key not in self.trials and len(self.trials)<self.expected,"invalid trial start")
            require(type(p.get("parameters")) is dict and key==digest(p["parameters"]),"trial parameter identity")
            self.trials[key]="started"
        elif kind in ("trial_completed","trial_failed"):
            key=p.get("trial_id")
            require(is_hash(key) and self.trials.get(key)=="started","invalid trial transition")
            require((kind=="trial_completed" and type(p.get("metrics")) is dict) or
                    (kind=="trial_failed" and type(p.get("error_type")) is str),"invalid outcome")
            if kind=="trial_completed":
                require(self.dataset or key in self.trial_datasets,"completed trial has no dataset")
            self.trials[key]="completed" if kind=="trial_completed" else "failed"
        elif kind=="run_completed":
            require((self.dataset or self.dataset_mode=="per_trial") and len(self.trials)==self.expected and all(x=="completed" for x in self.trials.values()),"incomplete trial grid")
            require(is_hash(p.get("report_sha256")) and type(p.get("report_name")) is str,"missing report identity")
            self.ended=True
            self.result=p
            self.success=True
        elif kind=="run_failed":
            require(type(p.get("error_type")) is str,"invalid failure")
            if "report_sha256" in p or "report_name" in p:
                require(is_hash(p.get("report_sha256")) and type(p.get("report_name")) is str,"invalid failed report identity")
                self.result=p
            self.ended=True
        else:
            raise ValueError("unknown event")

    @staticmethod
    def check_dataset(p):
        require(is_hash(p.get("manifest_sha256")) and is_hash(p.get("rows_sha256")),"invalid dataset hashes")
        require(type(p.get("row_count")) is int and p["row_count"]>0,"empty dataset")
        if "streams" in p:
            streams=p["streams"]
            require(type(streams) is dict and 1<=len(streams)<=64,"invalid streams")
            for name,v in streams.items():
                require(type(name) is str and name and type(v) is dict and set(v)=={"row_count","sha256"},"invalid stream")
                require(type(v["row_count"]) is int and v["row_count"]>0 and is_hash(v["sha256"]),"invalid stream identity")
            require(sum(v["row_count"] for v in streams.values())==p["row_count"] and digest(streams)==p["rows_sha256"],"stream identity mismatch")


def stream_identity(manifest,streams):
    entries={name:dict(row_count=len(rows),sha256=rows_digest(rows)) for name,rows in streams.items()}
    return dict(manifest_sha256=digest(manifest),rows_sha256=digest(entries),
                row_count=sum(x["row_count"] for x in entries.values()),streams=entries)


class Journal:
    def __init__(self,root,experiment,protocol_sha256,expected_trials,run_id=None,*,dataset_mode="shared"):
        self.run_id=run_id or uuid.uuid4().hex
        require(type(self.run_id) is str and re.fullmatch("[0-9a-f]{32}",self.run_id),"invalid run id")
        path=Path(root)/"registry"
        path.mkdir(parents=True,exist_ok=True)
        self.path=path/(self.run_id+".jsonl")
        self.seq=0
        self.previous=ZERO
        self.bytes=0
        self.state=State()
        self.poisoned=False
        self.stream=self.path.open("xb")
        try:
            self.append("run_started",dict(experiment=experiment,protocol_sha256=protocol_sha256,
                expected_trials=expected_trials,dataset_mode=dataset_mode,code=code_identity(),scope="development_only",holdout_read=False,
                historical_trial_count="unknown",promotion_authorized=False))
        except BaseException:
            self.stream.close()
            raise

    def append(self,kind,payload):
        require(not self.poisoned,"journal write failed")
        body=dict(version=VERSION,run_id=self.run_id,seq=self.seq,previous_sha256=self.previous,
                  wall_ns=time.time_ns(),kind=kind,payload=payload)
        checksum=digest(body)
        line=canonical(dict(body,sha256=checksum))+b"\n"
        require(len(line)<=MAX_LINE and self.bytes+len(line)<=MAX_FILE,"journal cap")
        self.state.apply(kind,payload)
        try:
            self.stream.write(line)
            self.stream.flush()
            os.fsync(self.stream.fileno())
        except BaseException:
            self.poisoned=True
            raise
        self.previous=checksum
        self.seq+=1
        self.bytes+=len(line)

    def dataset(self,manifest,rows):
        self.append("dataset",dict(manifest_sha256=digest(manifest),rows_sha256=rows_digest(rows),
                                  row_count=len(rows)))

    def dataset_streams(self,manifest,streams,trial_id=None):
        payload=stream_identity(manifest,streams)
        if trial_id is not None:
            self.append("trial_dataset",dict(payload,trial_id=trial_id))
        else:
            self.append("dataset",payload)

    def trial(self,labels,config):
        params=dict(labels=labels,config=config if type(config) is dict else asdict(config))
        key=digest(params)
        self.append("trial_started",dict(trial_id=key,parameters=params))
        return key

    def complete(self,key,metrics):
        self.append("trial_completed",dict(trial_id=key,metrics=metrics))

    def fail_trial(self,key,exc):
        self.append("trial_failed",dict(trial_id=key,error_type=type(exc).__name__))

    def finish(self,report_path):
        p=Path(report_path)
        self.append("run_completed",dict(report_name=p.name,report_sha256=file_digest(p)))

    def finish_failed(self,report_path,error_type):
        p=Path(report_path)
        self.append("run_failed",dict(error_type=error_type,report_name=p.name,report_sha256=file_digest(p)))

    def __enter__(self):
        return self

    def __exit__(self,typ,exc,tb):
        try:
            if not self.state.ended and not self.poisoned:
                self.append("run_failed",dict(error_type=typ.__name__ if typ else "MissingTerminal"))
                if typ is None:
                    raise ValueError("journal closed without completed report")
        finally:
            self.stream.close()


def strict_object(pairs):
    obj={}
    for k,v in pairs:
        require(k not in obj,"duplicate JSON key")
        obj[k]=v
    return obj


def reject_constant(value):
    raise ValueError("non-finite JSON constant: "+value)


def verify(path,report=None):
    state=State()
    previous=ZERO
    run_id=None
    seq=total=0
    with Path(path).open("rb") as f:
        while line:=f.readline(MAX_LINE+1):
            total+=len(line)
            require(len(line)<=MAX_LINE and total<=MAX_FILE and line.endswith(b"\n"),"truncated or oversized journal")
            event=json.loads(line,object_pairs_hook=strict_object,parse_constant=reject_constant)
            require(type(event) is dict and set(event)=={"version","run_id","seq","previous_sha256","wall_ns","kind","payload","sha256"},"event schema")
            require(canonical(event)+b"\n"==line,"noncanonical event bytes")
            checksum=event.pop("sha256")
            require(event["version"]==VERSION and type(event["seq"]) is int and event["seq"]==seq and event["previous_sha256"]==previous and checksum==digest(event),"chain mismatch")
            require(type(event["wall_ns"]) is int and event["wall_ns"]>=0,"invalid wall time")
            if run_id is None:
                run_id=event["run_id"]
                require(type(run_id) is str and re.fullmatch("[0-9a-f]{32}",run_id),"invalid run id")
            require(event["run_id"]==run_id,"mixed run identity")
            state.apply(event["kind"],event["payload"])
            previous=checksum
            seq+=1
    require(state.started,"empty journal")
    checked=False
    if report is not None:
        require(state.result is not None and Path(report).name==state.result["report_name"] and file_digest(report)==state.result["report_sha256"],"report mismatch")
        checked=True
    counts={k:sum(x==k for x in state.trials.values()) for k in ("started","completed","failed")}
    return dict(version=VERSION,run_id=run_id,events=seq,head_sha256=previous,expected_trials=state.expected,
                trial_counts=counts,status="completed" if state.success else "failed" if state.ended else "incomplete",
                report_verified=checked,historical_trial_count="unknown",promotion_authorized=False,
                scope="journal integrity and transitions only; not authenticated, complete lifetime inventory or independent result verification")


def main():
    import argparse
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("journal",type=Path)
    p.add_argument("--report",type=Path)
    a=p.parse_args()
    try:
        r=verify(a.journal,a.report)
        print(json.dumps(r,indent=2))
        return 0 if r["status"]=="completed" else 2
    except (ValueError,OSError,TypeError,KeyError,RecursionError) as e:
        print(json.dumps(dict(error=str(e))),file=sys.stderr)
        return 1


if __name__=="__main__":
    sys.exit(main())
