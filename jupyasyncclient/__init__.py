"""Async kernel client for Jupyter Server via HTTP/WebSocket

Modules:

- `jupyasyncclient.files`: Files and cells over the gateway's contents and cells APIs
- `jupyasyncclient.sessions`: Async client for Jupyter sessions over `/api/sessions`
- `jupyasyncclient.ssh`: SSH-over-WebSocket ProxyCommand client, session store, and `.ssh/config` updater for Rustygate, Solveit, and Colab
- `jupyasyncclient.term`: A client for gateway-hosted terminals: REST lifecycle plus one websocket attachment"""

__version__ = "0.2.33"











from jupywire.route import JmsgQueues
from .core import *
from .term import *
from .files import *
from .sessions import *
from .http import *
