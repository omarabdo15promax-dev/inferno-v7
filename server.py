import asyncio, json, os, secrets, string
from pathlib import Path
from aiohttp import web, WSMsgType
ROOT=Path(__file__).resolve().parent
rooms={}
async def send(ws,data):
    if ws is not None and not ws.closed:
        try: await ws.send_json(data)
        except (ConnectionError, RuntimeError): pass
async def index(request):
    return web.FileResponse(ROOT/'index.html',headers={'Cache-Control':'no-cache'})
async def health(request): return web.Response(text='ok')
async def ws_handler(request):
    ws=web.WebSocketResponse(heartbeat=25,max_msg_size=32768)
    await ws.prepare(request)
    code=None; slot=None; room=None
    try:
        async for msg in ws:
            if msg.type!=WSMsgType.TEXT: continue
            try: d=json.loads(msg.data)
            except (ValueError, TypeError): continue
            if not isinstance(d,dict): continue
            t=d.get('t')
            if room is None:
                name=str(d.get('name','Player'))[:16]
                if d.get('version')!=8:
                    await send(ws,{'t':'error','message':'يرجى تحديث اللعبة إلى V8 ثم Ctrl+F5'}); break
                if t=='create':
                    if len(rooms)>=500:
                        await send(ws,{'t':'error','message':'الخادم ممتلئ'}); break
                    while True:
                        code=''.join(secrets.choice('ABCDEFGHJKLMNPQRSTUVWXYZ23456789') for _ in range(6))
                        if code not in rooms: break
                    slot=0; room={'members':{0:ws},'state':None}; rooms[code]=room
                    await send(ws,{'t':'created','code':code})
                elif t=='join':
                    code=str(d.get('code','')).upper(); room=rooms.get(code)
                    if room is None:
                        await send(ws,{'t':'error','message':'الغرفة غير موجودة'}); break
                    slot=next((i for i in (1,2,3) if i not in room['members']),None)
                    if slot is None:
                        room=None; await send(ws,{'t':'error','message':'الغرفة ممتلئة'}); break
                    room['members'][slot]=ws
                    await send(ws,{'t':'joined','slot':slot,'code':code})
                    if room['state']: await send(ws,room['state'])
                    await send(room['members'].get(0),{'t':'member','slot':slot,'joined':True,'name':name})
                else: continue
            elif t=='state' and slot==0 and isinstance(d.get('players'),list) and len(d['players'])==4:
                room['state']=d
                await asyncio.gather(*(send(c,d) for i,c in list(room['members'].items()) if i!=0))
            elif t=='input' and slot!=0:
                await send(room['members'].get(0),{'t':'input','slot':slot,**{k:d.get(k) for k in ('x','z','j','run','rescue','ritual')}})
            elif t=='puzzle' and slot!=0:
                await send(room['members'].get(0),{'t':'puzzle','slot':slot,'key':d.get('key'),'stage':d.get('stage')})
    finally:
        if room is not None and slot is not None:
            if slot==0:
                rooms.pop(code,None)
                await asyncio.gather(*(c.close() for i,c in list(room['members'].items()) if i!=0),return_exceptions=True)
            elif room['members'].get(slot) is ws:
                room['members'].pop(slot,None)
                await send(room['members'].get(0),{'t':'member','slot':slot,'joined':False})
    return ws
app=web.Application(); app.add_routes([web.get('/',index),web.get('/health',health),web.get('/ws',ws_handler)])
if __name__=='__main__': web.run_app(app,host='0.0.0.0',port=int(os.environ.get('PORT','10000')))
