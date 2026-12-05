import asyncio

import uvicorn

from Backend.config import Telegram
from Backend.fastapi.main import app

#----- Repair router: fixes stored episode metadata (wrong-season data).
# Registered here so every entry point (python -m Backend, uvicorn CLI)
# serves the /api/admin/tools/repair-episodes endpoints.
from Backend.fastapi.routes.repair_routes import repair_router
app.include_router(repair_router)

#----- Maintenance router: admin control over the automatic maintenance
# engine (chunk merge + metadata heal + dead-entry cleanup).
from Backend.fastapi.routes.maintenance_routes import maintenance_router
app.include_router(maintenance_router)


#----- Automatic maintenance: one pass ~90s after boot (lets MongoDB and
#----- Telegram clients warm up), then re-runs on the configured schedule.
#----- Merges legacy split chunks, heals wrong-season metadata, removes
#----- dead entries — registered here so every entry point gets it.
@app.on_event("startup")
async def _maintenance_autostart():
    from Backend.helper.maintenance import auto_maintenance_loop
    asyncio.create_task(auto_maintenance_loop())

#----- Uvicorn server bound to the FastAPI app
Port = Telegram.PORT
config = uvicorn.Config(
    app=app,
    host="0.0.0.0",
    port=Port,
    loop="uvloop",
    http="httptools",
    timeout_keep_alive=60,
    timeout_graceful_shutdown=5,
)
server = uvicorn.Server(config)
