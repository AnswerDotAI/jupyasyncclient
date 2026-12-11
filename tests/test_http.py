from jupyasyncclient import JupyAsyncKernelClient, start_gateway

TIMEOUT = 30


async def test_comm_stream_aclose_on_early_exit(tmp_path):
    "Exiting a streaming CommTransport response early from another thread does not raise KeyError or leak comms."
    gw = start_gateway(('rustygate', '--root', tmp_path))
    try:
        async with await JupyAsyncKernelClient.connect(gw.url, timeout=TIMEOUT) as kc:
            rep = await kc.reply('''import asyncio, comm
from jupyasyncclient.http import CommTransport, http_client

async def run():
    async with http_client('http://rustygate', transport=CommTransport()) as c:
        for _ in range(300):
            async with c.stream('GET', '/') as r:
                async for line in r.aiter_lines():
                    if line: break

await asyncio.get_running_loop().run_in_executor(None, lambda: asyncio.run(run()))
await asyncio.sleep(0.05)
assert not comm.get_comm_manager().comms''', timeout=TIMEOUT)
            assert rep['content']['status'] == 'ok', rep['content'].get('evalue')
    finally: gw.stop()
