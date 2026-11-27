"""Run the gateway: python -m hazardmesh_gateway. Port from env portNumber (Condense "Expose HTTPs"), else PORT, else 8080."""
import logging
import os
import sys

import uvicorn

from .app import create_app
from .feed import KafkaFeed
from .state import Config


def main() -> int:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), stream=sys.stderr,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    cfg = Config.from_env()
    from .kafka_io import KafkaSink

    sink = KafkaSink("hazardmesh-gateway")
    app = create_app(cfg, feed=KafkaFeed(cfg), producer=sink.send)
    port = int(os.environ.get("portNumber") or os.environ.get("PORT") or 8080)
    uvicorn.run(app, host="0.0.0.0", port=port, log_level="info", access_log=False, proxy_headers=True,
                forwarded_allow_ips="*", timeout_keep_alive=75)
    sink.flush(5)
    return 0


raise SystemExit(main())
