'''
Configuration and launch MicroAgents with shipped launcher.
Configuration file is a python-file with 3 dictionaries:
AGENT, BUS and BROKER, where specified all settings.
Launcher can run microagents from one or several files.

.. code-block::  shell

    $ marun myproject.app1 myproject.app2


Each microagent is launched in a separate os process, and the launcher works
as a supervisor. All agents started by a single command are called a deployment
group and start/stop at the same time. If one of the agents stops, the launcher
stops the entire group.


Supervising and heartbeat
-------------------------

The master process (AgentsManager) watches every agent process with two checks:

* the process is alive (a dead process fails the group immediately);
* the heartbeat counter of the process changes (a hung event loop does not tick).

Every agent process publishes a tick counter to its own slot of a shared
memory block every second. The block is named ``microagent-<master pid>-<hex>``
in /dev/shm and is unlinked by the master on shutdown. When the counter of a
live process does not change for HEARTBEAT_TTL (30 sec), the master considers
the agent failed (a long event loop hang or a failed healthcheck, see below)
and stops the entire group.

Note: a master killed with SIGKILL (or by OOM) can not unlink its block,
so it stays in /dev/shm. Such a stale block is recognizable by the dead pid
in its name and can be removed manually: ``ls /dev/shm/microagent-*``.
Starting with an empty AGENT dict is an error, nothing to supervise.


Agent healthcheck
-----------------

An agent can override the async method :meth:`~microagent.agent.MicroAgent.healthcheck`
(MicroAgent) to publish its own state. It is called every second in the agent
process; when it returns ``False`` (or raises), the process stops ticking
its heartbeat counter, so the master detects the failed agent
after HEARTBEAT_TTL and stops the whole group.
'''

import argparse
import asyncio
import importlib
import logging
import multiprocessing
import os
import secrets
import signal
import time

from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from functools import partial
from itertools import chain
from multiprocessing.shared_memory import SharedMemory
from typing import TYPE_CHECKING, Any


if TYPE_CHECKING:
    from .agent import MicroAgent
    from .broker import AbstractQueueBroker
    from .bus import AbstractSignalBus


CFG_T = tuple[str, dict[str, Any]]

__all__ = (
    'GroupInterrupt',
    'init_agent',
    'load_configuration',
    'run'
)


MASTER_WATCHER_PERIOD = 5  # sec
HEARTBEAT_PERIOD = 1  # sec
HEARTBEAT_TTL = 30  # sec, counter must change at least once per period
# (spared for sync imports in init_agent, they block the event loop)
HEARTBEAT_SLOT_SIZE = 8  # bytes, int64 counter for each agent process
GRACEFUL_STOP_TIMEOUT = 30  # sec

logger = logging.getLogger('microagent.run')


class GroupInterrupt(SystemExit):
    pass


class ServerInterrupt(Exception):
    ''' Graceful server interruption '''


class HeartbeatCounter:
    '''
        Writer-side of the heartbeat: int64 tick counter in the own slot
        of the shared memory block. The agent process ticks it periodically,
        the master process (HeartbeatMonitor) reads it for liveness control.

        Attaches to the existing shared memory block ``shm_name``,
        the slot ``slot`` must be within the block size.
    '''

    def __init__(self, shm_name: str, slot: int) -> None:
        self._shm = SharedMemory(name=shm_name)
        buf = self._shm.buf
        assert buf is not None  # noqa: S101 -- always mapped here
        if not 0 <= slot < len(buf) // HEARTBEAT_SLOT_SIZE:
            raise ValueError(f'slot {slot} is out of block {shm_name} bounds')

        self._buf = buf  # память держится открытым shm, buf не может стать None
        self._offset = slot * HEARTBEAT_SLOT_SIZE

    def value(self) -> int:
        ''' Read the current counter value of the slot '''

        return int.from_bytes(
            self._buf[self._offset:self._offset + HEARTBEAT_SLOT_SIZE], 'big')

    def tick(self) -> None:
        ''' Increment the counter, monotonically growing tick number '''

        value = self.value() + 1
        self._buf[self._offset:self._offset + HEARTBEAT_SLOT_SIZE] = \
            value.to_bytes(HEARTBEAT_SLOT_SIZE, 'big')

    def close(self) -> None:
        ''' Detach from the shared memory block (does not unlink it) '''

        self._shm.close()

    def __enter__(self) -> 'HeartbeatCounter':
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()


class HeartbeatMonitor:
    '''
        Master-side of the heartbeat: owns the shared memory block with
        one int64 slot per agent process and tracks the tick progress.

        ``check(slot)`` reports the stall of the slot -- the counter of
        a live agent process has not been changed for more than HEARTBEAT_TTL
        (a hung event loop does not tick).

        The block is named after the master pid with a random suffix
        (``microagent-<pid>-<hex>``), so a block left in /dev/shm by a
        SIGKILL-ed (or OOM-killed) master can be recognized by its pid part
        and removed manually:
        ``ls /dev/shm/microagent-*`` and check that the pid is dead.
    '''

    def __init__(self, count: int) -> None:
        # Имя по pid мастера со случайным суффиксом: утечку после kill -9 видно
        # в /dev/shm по pid-части и можно удалить руками, а случайный суффикс
        # исключает коллизию (в т.ч. при переиспользовании pid).
        while True:
            try:
                self._shm = SharedMemory(
                    name=f'microagent-{os.getpid()}-{secrets.token_hex(4)}',
                    create=True,
                    size=HEARTBEAT_SLOT_SIZE * max(count, 1),  # минимум один слот
                )
                break
            except FileExistsError:  # коллизия имени, практически невозможна
                continue

        self._count = count
        self._last_value = [0] * count
        self._last_time = [time.monotonic()] * count

        buf = self._shm.buf
        assert buf is not None  # noqa: S101 -- just created, always mapped here
        self._buf = buf  # память держится открытым shm, buf не может стать None

    @property
    def shm_name(self) -> str:
        ''' Name of the shared memory block, for passing to agent processes '''

        return self._shm.name

    def check(self, slot: int) -> bool:
        ''' True when the slot's counter is stalled (no changes for HEARTBEAT_TTL) '''

        if not 0 <= slot < self._count:
            raise ValueError(f'slot {slot} is out of monitor bounds')

        offset = slot * HEARTBEAT_SLOT_SIZE
        value = int.from_bytes(
            self._buf[offset:offset + HEARTBEAT_SLOT_SIZE], 'big')

        if value != self._last_value[slot]:  # counter changed -- agent is beating
            self._last_value[slot] = value
            self._last_time[slot] = time.monotonic()
            return False

        return time.monotonic() - self._last_time[slot] > HEARTBEAT_TTL

    def close(self) -> None:
        ''' Detach from the shared memory block '''

        self._shm.close()

    def unlink(self) -> None:
        ''' Destroy the shared memory block (master only, after close) '''

        self._shm.unlink()


def load_configuration(config_path: str) -> Iterator[tuple[str, CFG_T]]:
    '''
        Load configuration from module and prepare it for initializing agents.
        Returns list of unfolded configs for each agent.

        The configuration module may contain optional ``CONFIG`` variable with
        a path to the signals/queues JSON file (e.g. ``'file://signals.json'``).
        When present, ``configure()`` is called automatically to load signals
        and queues before processing BUS, BROKER and AGENT dictionaries.

        .. code-block:: python

            CONFIG = 'file://signals.json'

            BUS = { ... }
            BROKER = { ... }
            AGENT = { ... }

    '''

    mod = importlib.import_module(config_path)

    config = getattr(mod, 'CONFIG', None)
    if isinstance(config, str):
        from . import configure as _configure  # noqa: PLC0415 circular import
        _configure(config)

    _buses = dict(_configuration(getattr(mod, 'BUS', {})))
    _brokers = dict(_configuration(getattr(mod, 'BROKER', {})))

    for name, (backend, cfg) in _configuration(getattr(mod, 'AGENT', {})):
        cfg['bus'] = _buses.get(cfg.pop('bus', None))
        cfg['broker'] = _brokers.get(cfg.pop('broker', None))
        yield name, (backend, cfg)


def _configuration(data: dict[str, dict[str, str]]) -> Iterator[tuple[str, CFG_T]]:
    for name, params in data.items():
        if backend := params.get('backend'):
            yield name, (backend, {k: v for k, v in params.items() if k != 'backend'})


def init_agent(backend: str, cfg: dict[str, Any]) -> 'MicroAgent':
    '''
        Import and load all using backends from config,
        initialize it and returns not started MicroAgent instance
    '''

    bus: AbstractSignalBus | None = None
    broker: AbstractQueueBroker | None = None
    _bus: CFG_T | None = cfg.pop('bus', None)
    _broker: CFG_T | None = cfg.pop('broker', None)

    if _bus:
        bus = _import(_bus[0])(**_bus[1])

    if _broker:
        broker = _import(_broker[0])(**_broker[1])

    return _import(backend)(bus=bus, broker=broker, **cfg)


def _import(path: str) -> type:
    mod = importlib.import_module(path.rsplit('.', 1)[0])
    return getattr(mod, path.rsplit('.', 1)[-1])


def run_agent(
    name: str,
    backend: str,
    cfg: dict[str, Any],
    shm_name: str,
    slot: int,
) -> None:
    '''
        Initialize MicroAgent instance from config and run it forever
        Contains handling for process control

        The process publishes a heartbeat counter to the shared memory
        slot ``slot`` of the block ``shm_name`` for the master process
        liveness control.
    '''
    logger.info('AgentProc[%s]: run on pid#%s', name, os.getpid())

    asyncio.run(_run_agent(name, backend, cfg, shm_name, slot))

    logger.info('AgentProc[%s]: stoped pid#%s', name, os.getpid())


async def _restart_heartbeat(
    loop: asyncio.AbstractEventLoop,
    heartbeat_task: asyncio.Task,
    shm_name: str,
    slot: int,
    agent: 'MicroAgent',
) -> asyncio.Task:
    ''' Recreate the heartbeat task bound to the created agent (publish its healthcheck) '''

    heartbeat_task.cancel()
    with suppress(asyncio.CancelledError):
        await heartbeat_task

    return loop.create_task(_heartbeat(shm_name, slot, agent))


async def _init_and_start(
    loop: asyncio.AbstractEventLoop,
    heartbeat_task: asyncio.Task,
    name: str,
    backend: str,
    cfg: dict[str, Any],
    shm_name: str,
    slot: int,
    agent: 'MicroAgent',
) -> asyncio.Task:
    ''' Bind the created agent's healthcheck to heartbeat and start it '''

    heartbeat_task = await _restart_heartbeat(loop, heartbeat_task, shm_name, slot, agent)
    await agent.start()  # wait when servers used
    logger.debug('AgentProc[%s]: started', name)

    return heartbeat_task


async def _run_agent(
    name: str,
    backend: str,
    cfg: dict[str, Any],
    shm_name: str,
    slot: int,
) -> None:
    loop = asyncio.get_running_loop()

    # Interrupt process when master shutdown
    loop.add_signal_handler(signal.SIGINT, partial(_interrupter, name, 'INT'))
    loop.add_signal_handler(signal.SIGTERM, partial(_interrupter, name, 'TERM'))

    # Check master & force break
    watcher_handle = loop.call_later(MASTER_WATCHER_PERIOD, _master_watcher, name)

    # Heartbeat for master: liveness of this process and its event loop.
    # The task is recreated after agent creation to publish its healthcheck().
    heartbeat_task = loop.create_task(_heartbeat(shm_name, slot))

    agent: MicroAgent | None = None
    exit_code = 0

    try:
        agent = init_agent(backend, cfg)  # отдельно от await: agent жив даже при interrupt
        heartbeat_task = await _init_and_start(
            loop, heartbeat_task, name, backend, cfg, shm_name, slot, agent)

        while True:  # wait when no servers in agent
            logger.debug('AgentProc[%s]: alive', name)
            await asyncio.sleep(3600)

    except (KeyboardInterrupt, GroupInterrupt, ServerInterrupt) as exc:
        logger.info('AgentProc[%s]: Catch interrupt %s', name, exc)

        current = asyncio.current_task()
        for t in asyncio.all_tasks():
            if t is not current:
                t.cancel()

        await asyncio.sleep(.1)

    except Exception:
        logger.exception('AgentProc[%s]: Catch error', name)
        exit_code = 1  # failed agent must exit with failure code

    finally:
        watcher_handle.cancel()
        heartbeat_task.cancel()
        with suppress(asyncio.CancelledError):
            await heartbeat_task  # дофинали отмену, чтобы таск не остался висеть

        if agent is not None:
            await agent.stop()
        raise SystemExit(exit_code)


async def _heartbeat(shm_name: str, slot: int, agent: 'MicroAgent | None' = None) -> None:
    '''
        Tick the own heartbeat counter in shared memory every HEARTBEAT_PERIOD.
        When agent is provided, its healthcheck() gates the tick: False freezes
        the counter, so the master detects the failed agent after HEARTBEAT_TTL.
    '''

    with HeartbeatCounter(shm_name, slot) as counter:
        while True:
            await asyncio.sleep(HEARTBEAT_PERIOD)

            if agent is not None:
                try:
                    if not await agent.healthcheck():
                        logger.warning('AgentProc: healthcheck failed, freeze heartbeat')
                        continue  # тик не отправляем -- мастер засчитает stall

                except Exception:
                    logger.exception('AgentProc: healthcheck raised, freeze heartbeat')
                    continue  # упавший health-check тоже замирает

            counter.tick()


def _interrupter(name: str, sig: str) -> None:
    logger.info('AgentProc[%s]: catch %s signal', name, sig)
    raise GroupInterrupt(sig)


def _master_watcher(name: str) -> None:
    asyncio.get_running_loop().call_later(MASTER_WATCHER_PERIOD, _master_watcher, name)

    if not (pid := getattr(multiprocessing.parent_process(), 'pid', None)):
        logger.warning('AgentProc[%s]: parent process not found, exiting...', name)
        raise SystemExit()

    try:
        os.kill(pid, 0)  # check master process
    except ProcessLookupError as exc:
        logger.warning('AgentProc[%s]: parent process#%s closed, exiting...', name, pid)
        raise SystemExit() from exc


class AgentsManager:
    '''
        AgentsManager is a supervisor for launching and control group of microagents.
        When we run AgentsManager, it fork daemon process, strat microagent in the it,
        and wait when it finished or failed, then send SIGTERM for all other working processes.
    '''

    mp_ctx: multiprocessing.context.DefaultContext
    processes: dict[int, tuple[int, multiprocessing.process.BaseProcess]]
    cfg: list[tuple[str, CFG_T]]
    running: bool
    monitor: HeartbeatMonitor | None

    def __init__(self, cfg: list[tuple[str, CFG_T]]) -> None:
        self.mp_ctx = multiprocessing.get_context()
        self.processes = {}
        self.cfg = cfg
        self.running = False
        self.monitor = None

        signal.signal(signal.SIGTERM, self._signal_cb)
        signal.signal(signal.SIGINT, self._signal_cb)

    def _signal_cb(self, signum: int, *args: Any) -> None:
        signame = {2: 'INT', 15: 'TERM'}.get(signum, signum)
        logger.info('AgentsManager: catch %s', signame)
        self.running = False

    def start(self) -> None:
        ''' Starting and keep running unix-processes with agents '''

        self.running = True
        logger.info('AgentsManager: starting...')

        # Heartbeat control: one int64 counter slot per agent process
        self.monitor = HeartbeatMonitor(len(self.cfg))

        for slot, (name, _cfg) in enumerate(self.cfg):
            proc = self.mp_ctx.Process(
                target=run_agent,
                name=name,
                args=(name, *_cfg, self.monitor.shm_name, slot),
                daemon=True)
            proc.start()

            assert proc.pid is not None  # noqa: S101
            self.processes[proc.pid] = (slot, proc)  # slot bound to process explicitly
            logger.info('AgentsManager: %s started', name)

        logger.info('AgentsManager: started\n%s', self._get_state())

        while self.running:
            time.sleep(1)

            if self._check_failed():
                self.running = False  # one failed - all finished

        logger.info('AgentsManager: interrupt detected')
        self.close()

    def _check_failed(self) -> bool:
        ''' Detect dead or stalled processes, one failed process fails the group '''

        failed = False

        for slot, proc in self.processes.values():
            if not proc.is_alive():
                logger.error('AgentsManager: %s [exit=%s] is dead', proc.name, proc.exitcode)
                failed = True

            elif self.monitor and self.monitor.check(slot):
                logger.error(
                    'AgentsManager: %s heartbeat stalled (event loop hang?)', proc.name)
                failed = True

        return failed

    def close(self) -> None:
        ''' Terminating dependent processes '''

        logger.info('AgentsManager: force kill processes\n%s', self._get_state())

        for _slot, process in self.processes.values():
            logger.info('AgentsManager: terminate %s [%s]', process.name, process.pid)
            process.terminate()

        deadline = time.monotonic() + GRACEFUL_STOP_TIMEOUT

        def join_gracefully(process: multiprocessing.process.BaseProcess) -> None:
            # graceful-фаза: каждый процесс ждёт в рамках общего бюджета группы
            process.join(timeout=max(deadline - time.monotonic(), 0))
            if process.is_alive():
                logger.warning('AgentsManager: kill %s [%s]', process.name, process.pid)
                process.kill()
                process.join(timeout=1)

        # join всех процессов параллельно, суммарный бюджет -- GRACEFUL_STOP_TIMEOUT
        with ThreadPoolExecutor() as pool:
            for _ in pool.map(join_gracefully, [p for _s, p in self.processes.values()]):
                pass

        logger.info('AgentsManager: forked processes killed\n%s', self._get_state())

        if self.monitor:
            self.monitor.close()
            self.monitor.unlink()
            self.monitor = None

    def _get_state(self) -> str:
        result = []

        for pid, (_slot, proc) in self.processes.items():
            _color = 32 if proc.is_alive() else 31
            _state = 'running...' if proc.is_alive() else f'exit={proc.exitcode}'
            result.append(f'  {pid}: {proc.name} \x1b[{_color}m[{_state}]\x1b[0m')

        return '\n'.join(result)


def run() -> None:
    ''' Parse input and run '''

    parser = argparse.ArgumentParser(description='Run microagents')
    parser.add_argument('modules', metavar='MODULE_PATH', type=str, nargs='+',
        help='configuration modeles path')

    call_args = parser.parse_args()
    cfg = list(chain(*[load_configuration(module) for module in call_args.modules]))

    if not cfg:
        parser.error('no agents found in the given configuration modules')

    try:
        AgentsManager(cfg).start()
    finally:
        parser.exit(message='Exit\n')
