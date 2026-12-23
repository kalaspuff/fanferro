"""zyg475.py SECONDS WORKERS SPAN: clean pre-imported process -> thread uses fanferro first -> fork at a random time."""
import asyncio, collections, faulthandler, os, random, signal, subprocess, sys, threading, time, warnings
import fanferro
from fanferro.testing import memory_client
warnings.simplefilter("ignore", DeprecationWarning)
memory_client()
SECS, WORKERS, SPAN = float(sys.argv[1]), int(sys.argv[2]), float(sys.argv[3])
async def use():
    async with memory_client() as client:
        topic, queue = client.topic("t"), client.queue("q")
        queue.subscribe_to(topic, raw_message_delivery=False)
        await queue.send(b"x", type="t", attributes={"n": 1, "b": b"1"})
        await topic.publish({"n": 1}, type="t")
        await queue.send_batch([b"y", b"z"], type="t")
def trial(seed):
    rnd = random.Random(seed)
    thread = threading.Thread(target=lambda: asyncio.run(use())); thread.start()
    kids = {}
    for _ in range(4):
        d = rnd.random() * SPAN / 2; time.sleep(d)
        pid = os.fork()
        if pid == 0:
            f = open(f"/tmp/ft/h475/{os.getpid()}.py", "w"); faulthandler.dump_traceback_later(8, file=f, exit=False)
            asyncio.run(use())
            faulthandler.cancel_dump_traceback_later(); os.unlink(f.name); os._exit(0)
        kids[pid] = d
    thread.join(); end = time.monotonic() + 12; bad = 0
    for pid, d in kids.items():
        while (r := os.waitpid(pid, os.WNOHANG)) == (0, 0) and time.monotonic() < end: time.sleep(0.003)
        if r == (0, 0):
            bad = 1
            with open(f"/tmp/ft/h475/{pid}.gdb", "w") as f:
                f.write(f"delay {d}\n"); f.flush()
                subprocess.run(["gdb", "-q", "-batch", "-ex", "thread apply all bt 45", "-p", str(pid)], stdout=f, stderr=f)
            os.kill(pid, 9); os.waitpid(pid, 0)
        elif r[1]: bad = 2; open(f"/tmp/ft/h475/{pid}.status", "w").write(str(r))
    os._exit(bad)
t0 = time.monotonic(); running = set(); codes = collections.Counter(); n = os.getpid() * 1000
while running or time.monotonic() - t0 < SECS:
    while len(running) < WORKERS and time.monotonic() - t0 < SECS:
        n += 1; pid = os.fork()
        if pid == 0: trial(n)
        running.add(pid)
    pid, st = os.wait(); running.discard(pid); codes[st] += 1
print("children", sum(codes.values()) * 4, "trial statuses", dict(codes))
