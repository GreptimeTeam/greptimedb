#!/usr/bin/env python3
"""Prometheus remote write against a standalone with the object store WAL: existing tables and
tables created on write. usage: oswal-s3-bench-ddl.py <output> <seconds per step>"""
import http.client, os, shutil, signal, struct, subprocess, sys, threading, time, json, urllib.parse
HERE=os.path.dirname(os.path.abspath(__file__)); PORT=4000
def vi(n):
    o=b""
    while True:
        b=n&127; n>>=7
        if n: o+=bytes([b|128])
        else: return o+bytes([b])
def ld(f,b): return vi(f<<3|2)+vi(len(b))+b
def snappy(b):
    o=vi(len(b))
    for i in range(0,len(b),65536):
        c=b[i:i+65536]; o+=bytes([61<<2])+struct.pack("<H",len(c)-1)+c
    return o
def series(name,labels,ts):
    s=b"".join(ld(1,ld(1,k.encode())+ld(2,v.encode())) for k,v in [("__name__",name)]+labels)
    return ld(1,s+ld(2,vi(1<<3|1)+struct.pack("<d",1.0)+vi(2<<3)+vi(ts)))
def body(names,ts,hosts=1): return snappy(b"".join(series(n,[("host","h%d"%h)],ts) for n in names for h in range(hosts)))
class C:
    def __init__(s): s.c=http.client.HTTPConnection("127.0.0.1",PORT,timeout=120)
    def write(s,b):
        t=time.time(); s.c.request("POST","/v1/prometheus/write?db=public",b,{"Content-Type":"application/x-protobuf","Content-Encoding":"snappy","X-Prometheus-Remote-Write-Version":"0.1.0"})
        r=s.c.getresponse(); d=r.read()
        if r.status//100!=2: raise Exception((r.status,d[:300]))
        return (time.time()-t)*1e3
    def sql(s,q):
        s.c.request("POST","/v1/sql?db=public",urllib.parse.urlencode({"sql":q}),{"Content-Type":"application/x-www-form-urlencoded"}); return json.loads(s.c.getresponse().read())
def load(n,secs,make):
    """n clients, make(client,i) -> body; returns requests/s, p50, p99, errors"""
    lat=[];err=[];end=time.time()+secs;t0=time.time()
    def w(k):
        c=C();i=0
        while time.time()<end:
            try: lat.append(c.write(make(k,i)))
            except Exception as e: err.append(str(e)); c=C()
            i+=1
    ts=[threading.Thread(target=w,args=(k,)) for k in range(n)]
    [t.start() for t in ts];[t.join() for t in ts]
    el=time.time()-t0; lat.sort()
    return len(lat)/el, lat[len(lat)//2], lat[int(len(lat)*.99)], err
NOW=int(time.time()*1000)
def main(out, secs):
    c = C(); res = {}
    def run(name, n, make):
        rate, p50, p99, err = load(n, secs, make)
        res[name] = {"clients": n, "requests_per_second": rate, "p50_ms": p50, "p99_ms": p99, "errors": len(err), "first_error": err[:1]}
        print(name, json.dumps(res[name]), flush=True)
    ex = ["old_%d" % i for i in range(20)]
    c.write(body(ex, NOW))
    run("existing", 8, lambda k, i: body(ex, NOW + i * 1000 + k, 5))
    for n in (1, 8, 32):
        run("create1_c%d" % n, n, lambda k, i, n=n: body(["n%d_%d_%d" % (n, k, i)], NOW))
    run("create50_c8", 8, lambda k, i: body(["b_%d_%d_%d" % (k, i, j) for j in range(50)], NOW))
    stop = []
    def ddl():
        d = C(); i = 0
        while not stop:
            d.write(body(["bg_%d" % i], NOW)); i += 1
    t = threading.Thread(target=ddl); t.start()
    run("existing_while_creating", 8, lambda k, i: body(ex, NOW + 10**7 + i * 1000 + k, 5))
    stop.append(1); t.join()
    q = c.sql("SELECT count(*) FROM information_schema.tables WHERE engine='metric'")
    res["metric_tables"] = q["output"][0]["records"]["rows"][0][0]
    json.dump(res, open(out, "w"), indent=1)
    if any(isinstance(v, dict) and v["errors"] for v in res.values()):
        sys.exit("some requests failed")
main(sys.argv[1], float(sys.argv[2]))
