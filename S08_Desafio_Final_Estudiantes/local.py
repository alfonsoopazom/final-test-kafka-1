"""Lanzador Docker de la sesión 8. Nunca modifica otros proyectos."""
import argparse
import os
import re
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent
KIT = (ROOT / ".kit").read_text().strip()
SUFFIXES = ("solicitar-reserva", "inventario-reservado", "liberar-reserva", "inventario-liberado", "actividad")
parser = argparse.ArgumentParser()
parser.add_argument("accion", choices=("preparar", "iniciar", "recompilar", "estado", "logs", "contratos", "metricas", "probar", "parar"))
parser.add_argument("run")
parser.add_argument("paso", nargs="?")
a = parser.parse_args()
if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,23}", a.run):
    parser.error("El run requiere 1–24 caracteres: minúsculas, números o guiones.")
env = os.environ.copy()
env.update(RUN_ID=a.run, TOPIC_PREFIX="s08", S08_KIT=KIT,
           S08_GATE_PEDIDOS=str(KIT=="d").lower(), S08_GATE_INVENTARIO=str(KIT=="a").lower(),
           SR_URL="http://127.0.0.1:"+os.getenv("S08_REGISTRY_PORT","28085"),
           PEDIDOS_URL="http://127.0.0.1:"+os.getenv("S08_PEDIDOS_PORT","28081"),
           INVENTARIO_URL="http://127.0.0.1:"+os.getenv("S08_INVENTARIO_PORT","28082"))
dc = ["docker", "compose", "-p", f"s08-{KIT}-{a.run}", "-f", str(ROOT/"compose.yaml")]

def run(args, capture=False):
    return subprocess.run(args,cwd=ROOT,env=env,text=True,check=True,capture_output=capture)
def compose(*args,capture=False): return run(dc+list(args),capture)
def script(name,*args): return run([sys.executable,str(ROOT/"scripts"/name),*args])
def wait(fn,label,seconds=100):
    last = None
    for _ in range(seconds):
        try:
            if fn(): return
        except (OSError, ValueError, subprocess.CalledProcessError) as exc: last = exc
        time.sleep(1)
    raise RuntimeError(f"No está listo: {label}; {last or 'sin señal de disponibilidad'}. Revise logs.")
def http(url):
    with urllib.request.urlopen(url,timeout=2) as r: return r.status==200
def kafka(*parts,capture=False): return compose("exec","-T","kafka",*parts,capture=capture)
def mongo(js):
    return compose("exec","-T","mongo","mongosh","mongodb://127.0.0.1:27017/admin?directConnection=true","--quiet","--eval",js,capture=True).stdout

try:
    if a.accion=="preparar":
        compose("pull","kafka","registry","mongo","redis")
        compose("build","pedidos")
    elif a.accion=="iniciar":
        compose("up","-d","kafka","mongo","redis")
        wait(lambda: "true" in mongo("print(db.adminCommand({ping:1}).ok===1)"),"Mongo")
        mongo('if(!db.hello().setName){printjson(rs.initiate({_id:"s08rs",members:[{_id:0,host:"mongo:27017"}]}))}')
        wait(lambda: "true" in mongo("print(db.hello().isWritablePrimary===true)"),"primario Mongo")
        wait(lambda: kafka("kafka-topics","--bootstrap-server","kafka:29092","--list",capture=True).returncode==0,"Kafka")
        for topic in SUFFIXES:
            kafka("kafka-topics","--bootstrap-server","kafka:29092","--create","--if-not-exists","--partitions","1","--replication-factor","1","--topic","s08-"+topic)
        compose("up","-d","registry")
        wait(lambda: http(env["SR_URL"]+"/subjects"),"registro Avro")
        script("registry.py","--registrar")
        compose("up","-d","--no-build","pedidos","inventario")
        for k in ("PEDIDOS_URL","INVENTARIO_URL"): wait(lambda: http(env[k]+"/lab/ready"),k)
        compose("ps")
    elif a.accion=="recompilar":
        compose("build","pedidos")
        compose("up","-d","--force-recreate","--no-build","pedidos","inventario")
        for k in ("PEDIDOS_URL","INVENTARIO_URL"): wait(lambda: http(env[k]+"/lab/ready"),k)
    elif a.accion=="estado": compose("ps")
    elif a.accion=="logs": compose("logs","--tail","65","pedidos","inventario")
    elif a.accion=="contratos": script("registry.py")
    elif a.accion=="metricas":
        cmd = dc + ["exec","-T","kafka","kafka-console-consumer","--bootstrap-server","kafka:29092","--topic","s08-actividad","--from-beginning","--timeout-ms","5000","--property","print.key=true"]
        r = subprocess.run(cmd,cwd=ROOT,env=env,text=True,capture_output=True,timeout=35)
        if r.returncode and "TimeoutException" not in r.stderr:
            sys.exit(r.stderr.strip() or "No se pudo consultar la proyección.")
        lines = [x for x in r.stdout.splitlines() if not a.paso or a.paso in x]
        print("\n".join(lines) if lines else "No se observaron filas para ese filtro en esta lectura.")
    elif a.accion=="probar":
        if KIT=="d":
            if a.paso not in ("seed","normal","pending","release","replay","cache"): parser.error("Indique seed, normal, pending, release, replay o cache.")
            script("demo.py",a.paso)
        else:
            if a.paso not in (None,"normal","extra"): parser.error("Indique normal o extra, o no especifique paso.")
            script("pruebas.py",*[{"normal":"--solo-normal","extra":"--avanzado"}[a.paso]] if a.paso else [])
    elif a.accion=="parar": compose("stop")
except (OSError, RuntimeError, subprocess.CalledProcessError) as exc:
    sys.exit(str(exc))
