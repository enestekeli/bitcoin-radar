"""Read-only NTP and host clock monitor. No clock adjustment or trading."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import math
import os
from pathlib import Path
import socket
import struct
import sys
import time

NS = 1_000_000_000
MS = 1_000_000
EPOCH = 2_208_988_800
ERA = 1 << 32
DEFAULT = ("time.cloudflare.com",)
MAX_ROUNDS = 288
MIN_INTERVAL = 300
MAX_INTERVAL = 3600
MAX_LOCAL_GAP = 2500 * MS
MAX_STEP = 20 * MS
MAX_RTT = 1000 * MS


def require(ok, msg):
    if not ok:
        raise ValueError(msg)


def stamp(ns):
    s, sub = divmod(ns, NS)
    return struct.pack("!II", (s + EPOCH) % ERA, sub * ERA // NS)


def unstamp(data, near_ns):
    s, f = struct.unpack("!II", data)
    require(s or f, "zero NTP timestamp")
    near = near_ns // NS + EPOCH
    whole = s + ((near - s + ERA//2)//ERA)*ERA
    return (whole - EPOCH)*NS + f*NS//ERA


def paired():
    """Bracket wall time with monotonic reads; expose sampling uncertainty."""
    before = time.monotonic_ns()
    wall = time.time_ns()
    after = time.monotonic_ns()
    return {"wall_ns": wall, "mono_ns": (before+after)//2, "bracket_ns": after-before}


def step(a, b):
    mono = b["mono_ns"]-a["mono_ns"]
    wall = b["wall_ns"]-a["wall_ns"]
    error = wall-mono
    return {"mono_gap_ns":mono,"wall_minus_mono_ns":error,
            "step_suspected":abs(error)>MAX_STEP,
            "sample_gap":not 0<mono<=MAX_LOCAL_GAP,
            "bracket_excess":max(a["bracket_ns"],b["bracket_ns"])>MS}


def decode(packet, sent, a, b):
    """RFC 5905 four timestamps; positive offset = server ahead of local.
    Unauthenticated diagnostic interval, not a certified UTC bound.
    """
    require(len(packet)==48 and len(sent)==8, "unsupported NTP packet size")
    flags, stratum = packet[0], packet[1]
    li, version, mode = flags>>6, (flags>>3)&7, flags&7
    require(version in (3,4) and mode==4, "invalid server mode/version")
    require(1<=stratum<=15, "unsynchronized or kiss-of-death stratum")
    require(li==0, "leap warning or unsynchronized server")
    require(packet[24:32]==sent, "originate timestamp mismatch")
    t1, t4 = a["wall_ns"], b["wall_ns"]
    t2, t3 = unstamp(packet[32:40],t1), unstamp(packet[40:48],t1)
    ref = unstamp(packet[16:24],t1)
    require(abs(t2-t1)<60*NS and 0<=t3-t2<=NS, "server time/processing out of range")
    require(ref<=t3 and t3-ref<=86400*NS, "stale or future server reference")
    drift=step(a,b)
    require(not drift["step_suspected"] and not drift["bracket_excess"],"local clock discontinuity")
    require(0<b["mono_ns"]-a["mono_ns"]<=MAX_RTT, "excessive local RTT")
    delay=(t4-t1)-(t3-t2)
    require(0<=delay<=MAX_RTT,"invalid NTP round-trip delay")
    root_delay=struct.unpack("!i",packet[4:8])[0]*NS//65536
    root_disp=struct.unpack("!I",packet[8:12])[0]*NS//65536
    require(abs(root_delay)<=NS and root_disp<=NS,"server root distance too large")
    precision_exp=struct.unpack("!b",packet[3:4])[0]
    require(-40<=precision_exp<=0,"unsupported server precision")
    precision=math.ceil(NS*2.0**precision_exp)
    offset=((t2-t1)+(t3-t4))//2
    # Conservative engineering estimate: RTT/2 + upstream root distance +
    # local sampling brackets, observed clock variation and 1ms allowance.
    uncertainty=(delay+max(root_delay,0)+1)//2+root_disp+precision+a["bracket_ns"]+b["bracket_ns"]+abs(drift["wall_minus_mono_ns"])+MS
    return {"offset_ns":offset,"delay_ns":delay,"root_delay_ns":root_delay,
            "root_dispersion_ns":root_disp,"stratum":stratum,"reference_age_ns":t3-ref,
            "server_receive_ns":t2,"server_transmit_ns":t3,
            "estimated_uncertainty_ns":uncertainty,
            "interval_ns":[offset-uncertainty,offset+uncertainty]}


def probe(host):
    row={"server":host,"peer":None,"sent_hex":None,"packet_hex":None,"send":None,"receive":None,"estimate":None,"error":None,"stop_server":False}
    try:
        # DNS resolution uses OS resolver; socket timeout is for UDP only.
        answers=socket.getaddrinfo(host,123,type=socket.SOCK_DGRAM)
        require(bool(answers),"no DNS result")
        family,kind,proto,_,addr=answers[0]
        with socket.socket(family,kind,proto) as s:
            s.settimeout(2)
            s.connect(addr)
            row["peer"]=str(addr[0])
            a=paired()
            sent=stamp(a["wall_ns"])
            row["send"],row["sent_hex"]=a,sent.hex()
            s.send(bytes([0x23])+bytes(39)+sent)
            packet=s.recv(1024)
            b=paired()
            row["receive"],row["packet_hex"]=b,packet.hex()
            if len(packet)>=48 and packet[1]==0:
                row["stop_server"]=True
            row["estimate"]=decode(packet,sent,a,b)
    except (OSError,ValueError,struct.error) as exc:
        row["error"]=str(exc)[:512]
    return row


def round_summary(rows, threshold):
    good=[r for r in rows if r["estimate"] is not None]
    # Require distinct endpoints as well as hostnames. Common upstream
    # references remain possible; this does not establish independence.
    peers={r["peer"] for r in good}
    result={"successful":len(good),"attempts":len(rows),"distinct_peers":len(peers),
            "agreement_interval_ns":None,"estimated_within_target":False,
            "max_abs_endpoint_ns":None}
    if not good:
        return result
    lo=max(r["estimate"]["interval_ns"][0] for r in good)
    hi=min(r["estimate"]["interval_ns"][1] for r in good)
    if lo<=hi:
        result["agreement_interval_ns"]=[lo,hi]
    # Use the union envelope for threshold qualification; intersection
    # alone would overstate confidence on correlated/untrusted servers.
    worst=max(abs(x) for r in good for x in r["estimate"]["interval_ns"])
    result["max_abs_endpoint_ns"]=worst
    result["estimated_within_target"]=len(good)==len(rows) and len(peers)>=2 and lo<=hi and worst<=threshold
    return result


def percentile(values,p):
    if not values:
        return None
    return sorted(values)[max(0,math.ceil(len(values)*p/100)-1)]


def monitor(output, rounds, interval, hosts, target_ms, probe_fn=probe):
    require(1<=rounds<=MAX_ROUNDS and MIN_INTERVAL<=interval<=MAX_INTERVAL and rounds*interval<=86400,"duration/round limits")
    require(1<=len(hosts)<=4 and len(set(hosts))==len(hosts),"server count/duplicates")
    require(1<=target_ms<=1000,"target limits")
    threshold=target_ms*MS
    seq=0
    previous=None
    bad_steps=local_gaps=bad_brackets=local_count=0
    completed=qualified=0
    extrema=[]
    stopped=set()
    with output.open("x",encoding="utf-8") as f, ThreadPoolExecutor(max_workers=len(hosts)) as pool:
        def emit(kind,**payload):
            nonlocal seq
            f.write(json.dumps({"version":1,"seq":seq,"kind":kind,**payload},allow_nan=False)+"\n")
            seq+=1
            f.flush()
            if kind!="local":
                os.fsync(f.fileno())

        def local():
            nonlocal previous,bad_steps,local_gaps,bad_brackets,local_count
            now=paired()
            d=None if previous is None else step(previous,now)
            if d:
                bad_steps+=int(d["step_suspected"])
                local_gaps+=int(d["sample_gap"])
                bad_brackets+=int(d["bracket_excess"])
            local_count+=1
            emit("local",clock=now,comparison=d)
            previous=now

        emit("run_begin",servers=list(hosts),rounds=rounds,interval_seconds=interval,
             target_ms=target_ms,scope="unauthenticated diagnostic; no clock correction")
        local()
        for index in range(rounds):
            began=time.monotonic_ns()
            fs={h:pool.submit(probe_fn,h) for h in hosts if h not in stopped}
            rows=[]
            while any(not future.done() for future in fs.values()):
                time.sleep(1)
                local()
            for h in hosts:
                r=fs[h].result() if h in fs else {"server":h,"peer":None,"estimate":None,"error":"server stopped after kiss-of-death","stop_server":True}
                if r["stop_server"]:
                    stopped.add(h)
                rows.append(r)
            summary=round_summary(rows,threshold)
            if summary["max_abs_endpoint_ns"] is not None:
                extrema.append(summary["max_abs_endpoint_ns"])
            completed+=1
            qualified+=int(summary["estimated_within_target"])
            emit("round",round=index,results=rows,summary=summary,completed_clock=paired())
            if len(stopped)==len(hosts):
                break
            if index+1<rounds:
                deadline=began+interval*NS
                while time.monotonic_ns()<deadline:
                    time.sleep(min(1,max(0,(deadline-time.monotonic_ns())/NS)))
                    local()
        local()
        result={"rounds_completed":completed,"rounds_requested":rounds,
                "qualified_rounds":qualified,"local_samples":local_count,
                "suspected_steps":bad_steps,"local_sample_gaps":local_gaps,"excessive_sampling_brackets":bad_brackets,
                "p99_observed_abs_endpoint_ns":percentile(extrema,99),
                "rounds_with_estimates":len(extrema),
                "all_observed_rounds_within_target":completed==rounds and qualified==rounds and not(bad_steps or local_gaps or bad_brackets),
                "scope":"sampled diagnostic only; no certification between samples, no authenticated NTP, no exchange clock or one-way latency measurement"}
        emit("run_end",summary=result)
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("output",type=Path)
    p.add_argument("--rounds",type=int,default=12)
    p.add_argument("--interval",type=int,default=300)
    p.add_argument("--servers",nargs="+",default=list(DEFAULT))
    p.add_argument("--target-ms",type=int,default=20)
    a=p.parse_args()
    try:
        report=monitor(a.output,a.rounds,a.interval,tuple(a.servers),a.target_ms)
        print(json.dumps(report,indent=2))
        return 0 if report["all_observed_rounds_within_target"] else 2
    except (OSError,ValueError,KeyboardInterrupt) as e:
        print(json.dumps({"error":str(e),"complete":False}),file=sys.stderr)
        return 1


if __name__=="__main__":
    sys.exit(main())
