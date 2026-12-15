import os,json,base64,urllib.request,urllib.error
from pathlib import Path
prefix=os.environ['TOPIC_PREFIX']; url=os.environ['SR_URL'].rstrip('/')
def req(path,data=None):
 r=urllib.request.Request(url+path, data=json.dumps(data).encode() if data is not None else None,headers={'Content-Type':'application/vnd.schemaregistry.v1+json'})
 with urllib.request.urlopen(r,timeout=15) as f:return json.load(f)
for name,suffix in {'SolicitarReserva':'solicitar-reserva','InventarioReservado':'inventario-reservado','LiberarReserva':'liberar-reserva','InventarioLiberado':'inventario-liberado'}.items():
 subject=prefix+'-'+suffix+'-value'; schema=(Path(__file__).resolve().parents[1]/'src/main/resources/avro'/f'{name}.avsc').read_text(); payload={'schemaType':'AVRO','schema':schema}
 # Solo el instructor autorizado puede registrar, tras comprobar política/compatibilidad.
 if '--registrar' in __import__('sys').argv:
  try:
   versions=req('/subjects/'+subject+'/versions')
  except urllib.error.HTTPError as e:
   if e.code!=404:raise
   versions=[]
  if versions and not req('/compatibility/subjects/'+subject+'/versions/latest',payload)['is_compatible']:raise RuntimeError('Incompatible: '+subject)
  req('/subjects/'+subject+'/versions',payload)
 found=req('/subjects/'+subject,payload); policy=req('/config/'+subject+'?defaultToGlobal=true')
 print(json.dumps({'subject':subject,'version':found['version'],'schemaId':found['id'],'politica':policy.get('compatibilityLevel') or policy.get('compatibility')}))
