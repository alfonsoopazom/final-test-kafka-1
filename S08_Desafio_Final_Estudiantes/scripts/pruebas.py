import os,json,time,sys,uuid,urllib.request,urllib.parse
from pathlib import Path
RUN=os.environ['RUN_ID']; P=os.getenv('PEDIDOS_URL','http://localhost:8081'); I=os.getenv('INVENTARIO_URL','http://localhost:8082'); WAIT=float(os.getenv('LAB_TIMEOUT','30'))
DATA=json.loads((Path(__file__).resolve().parents[1]/'datos/casos.json').read_text()); LOTE=uuid.uuid4().hex[:8];OUT=Path('evidencias')/RUN/LOTE;OUT.mkdir(parents=True,exist_ok=False)
def request(base,path,method='GET',body=None):
 data=json.dumps(body).encode() if body is not None else None
 with urllib.request.urlopen(urllib.request.Request(base+'/lab'+path,data=data,method=method,headers={'Content-Type':'application/json'}),timeout=15) as r:
  raw=r.read();return json.loads(raw) if raw else None
def until(fn,condition,label):
 end=time.monotonic()+WAIT
 while time.monotonic()<end:
  v=fn()
  if condition(v):return v
  time.sleep(.25)
 raise AssertionError('Timeout: '+label)
def identity(c):return RUN+'-'+LOTE+'-'+c['pedidoId'],RUN+'-'+LOTE+'-'+c['productoId']
def snapshot(c):
 p,prod=identity(c);return {'pedidos':request(P,'/inspect/'+p),'inventario':request(I,'/inspect/'+p),'stock':request(I,'/stock/'+prod)}
def state(v):return (v['pedidos']['pedido'] or {}).get('estado')
def capture(label,v):
 (OUT/(label+'.json')).write_text(json.dumps(v,indent=2,ensure_ascii=False));print(label, state(v) if isinstance(v,dict) and 'pedidos' in v else '', OUT/(label+'.json'))
def start(c,gate=False):
 p,prod=identity(c);request(I,'/stock','POST',{'productoId':prod,'disponible':c['stock']})
 if gate:request(I,'/gate/'+p+'?activo=true','PUT')
 request(P,'/pedidos','POST',{'pedidoId':p,'productoId':prod,'cantidad':c['cantidad'],'retiroAutorizado':c['retiroAutorizado']})
def terminal(c,expected):
 return until(lambda:snapshot(c),lambda v:state(v)==expected and all(d['estado']=='ENVIADO' for side in ('pedidos','inventario') for d in v[side]['outbox']),expected)
def replay(c,new=False):
 p,_=identity(c); meta=request(P,'/replay/'+p+'?nuevo='+str(new).lower(),'POST')
 return until(lambda:snapshot(c),lambda v:any(r['topic']==meta['topic'] and r['partition']==meta['partition'] and r['offset']==meta['offset'] for r in v['inventario']['recepciones']),'recepción efectiva replay')
def cache(c):
 p,_=identity(c);request(P,'/cache/'+p,'DELETE');return [request(P,'/pedidos/'+p),request(P,'/pedidos/'+p)]
def check(c,v,expected):
 p,prod=identity(c)
 pedido=v['pedidos']['pedido']
 reserva=v['inventario']['reserva']
 stock=v['stock']['disponible']
 assert pedido is not None,'Pedido inexistente'
 assert pedido['_id']==p
 assert pedido['correlacionId']==p+'-saga'
 assert pedido['estado']==expected
 assert reserva is not None,'Reserva inexistente'
 assert reserva['pedidoId']==p
 assert reserva['correlacionId']==p+'-saga'
 assert reserva['reservaId']==p+'-reserva'
 if expected=='CONFIRMADO':
  assert reserva['estado']=='RESERVADA'
  assert stock==c['stock']-c['cantidad']
 else:
  assert reserva['estado']=='LIBERADA'
  assert pedido['motivo']=='RETIRO_NO_AUTORIZADO'
  assert stock==c['stock']
def check_cache(reads,expected):
 assert len(reads)==2
 assert reads[0]['estado']==expected
 assert reads[1]['estado']==expected
 assert reads[0]['fuente']=='MONGO','La primera lectura debe ser una lectura fría desde MONGO'
 assert reads[1]['fuente']=='REDIS','La segunda lectura debe usar REDIS'
 assert reads[1]['ttl']>0,'El estado debe conservar un TTL positivo en Redis'
def check_replay(before,after):
 assert before['stock']['disponible']==after['stock']['disponible']
 assert before['inventario']['reserva']==after['inventario']['reserva']
 before_result=[d for d in before['inventario']['outbox'] if d['tipo']=='InventarioLiberado']
 after_result=[d for d in after['inventario']['outbox'] if d['tipo']=='InventarioLiberado']
 assert len(after_result)==1
 assert len(before_result)==len(after_result)
def check_pending(c,v):
 p,prod=identity(c)
 pedido=v['pedidos']['pedido']
 reserva=v['inventario']['reserva']
 assert pedido['estado']=='PENDIENTE_COMPENSACION'
 assert pedido['motivo']=='RETIRO_NO_AUTORIZADO'
 assert reserva['estado']=='RESERVADA'
 assert v['stock']['disponible']==c['stock']-c['cantidad']
 liberar=[d for d in v['pedidos']['outbox'] if d['tipo']=='LiberarReserva']
 assert len(liberar)==1
 assert liberar[0]['payload']['motivo']=='RETIRO_NO_AUTORIZADO'
 assert liberar[0]['payload']['eventoId']==p+'-liberar'

def main():
 for base,role in [(P,'pedidos'),(I,'inventario')]:
  assert request(base,'/ready')=={'role':role,'run':RUN},'Servicio o run incorrecto'
 a,b,c=DATA
 start(a);v=terminal(a,'CONFIRMADO');capture('A1',v);check(a,v,'CONFIRMADO')
 if '--solo-normal' in sys.argv: return
 start(b);v=terminal(b,'CANCELADO');capture('A2',v);check(b,v,'CANCELADO')
 w=replay(b);capture('A3',w);check(b,w,'CANCELADO');check_replay(v,w)
 reads=cache(b);capture('redis',reads);check_cache(reads,'CANCELADO')
 if '--avanzado' in sys.argv:
  z=replay(b,True);capture('A4',z);check(b,z,'CANCELADO');check_replay(w,z)
  start(c,True);p,_=identity(c)
  try:
   pending=until(lambda:snapshot(c),lambda v:state(v)=='PENDIENTE_COMPENSACION' and (v['inventario']['fallos'] or {}).get('intentos',0)>0,'fallo transitorio observado')
   capture('A5-pendiente',pending);check_pending(c,pending)
  finally:request(I,'/gate/'+p+'?activo=false','PUT')
  v=terminal(c,'CANCELADO');capture('A5-recuperado',v);check(c,v,'CANCELADO')
 print('Flujos ejecutados. Revisar aserciones y matriz; no confundir captura con aprobación.')
if __name__=='__main__':main()
