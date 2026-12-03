# mypy: ignore-errors
import asyncio
import importlib
import os
import time

from multiprocessing.shared_memory import SharedMemory
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest

from microagent.launcher import (
    GRACEFUL_STOP_TIMEOUT,
    HEARTBEAT_SLOT_SIZE,
    HEARTBEAT_TTL,
    AgentsManager,
    GroupInterrupt,
    HeartbeatCounter,
    HeartbeatMonitor,
    _run_agent,  # noqa: PLC2701
    init_agent,
    load_configuration,
    run,
    run_agent,
)


def test_load_configuration_ok(monkeypatch):
    cfg = MagicMock(
        BUS={
            'default': {
                'backend': 'microagent.tools.redis.RedisSignalBus',
                'dsn': 'redis://localhost',
                'prefix': 'APP',
            },
            'failed': {
                'dsn': 'redis://localhost',
            },
        },
        BROKER={
            'main': {
                'backend': 'microagent.tools.amqp.AMQPBroker',
                'dsn': 'amqp://guest:guest@localhost:5671/myhost',
            },
            'bro': {
                'backend': 'microagent.tools.redis.RedisSignalBus',
                'dsn': 'redis://localhost',
            },
            'failed': {
                'dsn': 'redis://localhost',
            },
        },
        AGENT={
            'agent1': {
                'backend': 'app.agent.AppAgent1',
                'bus': 'default',
                'broker': 'main',
            },
            'agent2': {
                'backend': 'app.agent.AppAgent2',
                'broker': 'bro',
            },
            'agent3': {
                'backend': 'app.agent.AppAgent3',
                'bus': 'default',
            },
            'agent4': {
                'backend': 'app.agent.AppAgent4',
            },
            'failed': {
                'bus': 'failed',
            }
        }
    )

    _BUS = (
        'microagent.tools.redis.RedisSignalBus',
        {'dsn': 'redis://localhost', 'prefix': 'APP'}
    )

    _BROKER1 = (
        'microagent.tools.amqp.AMQPBroker',
        {'dsn': 'amqp://guest:guest@localhost:5671/myhost'}
    )

    _BROKER2 = (
        'microagent.tools.redis.RedisSignalBus',
        {'dsn': 'redis://localhost'}
    )

    monkeypatch.setattr(importlib, 'import_module', lambda x: cfg)

    data = list(load_configuration('path'))

    assert len(data) == 4
    assert data[0] == ('agent1', ('app.agent.AppAgent1', {'bus': _BUS, 'broker': _BROKER1}))
    assert data[1] == ('agent2', ('app.agent.AppAgent2', {'bus': None, 'broker': _BROKER2}))
    assert data[2] == ('agent3', ('app.agent.AppAgent3', {'bus': _BUS, 'broker': None}))
    assert data[3] == ('agent4', ('app.agent.AppAgent4', {'bus': None, 'broker': None}))


def test_init_agent_ok(monkeypatch):
    _BUS = (
        'microagent.tools.redis.RedisSignalBus',
        {'dsn': 'redis://localhost', 'prefix': 'APP'}
    )

    _BROKER = (
        'microagent.tools.amqp.AMQPBroker',
        {'dsn': 'amqp://guest:guest@localhost:5671/myhost'}
    )

    agent = MagicMock()
    AppAgent = MagicMock(return_value=agent)
    mod = MagicMock(AppAgent=AppAgent)
    monkeypatch.setattr(importlib, 'import_module', Mock(return_value=mod))

    assert init_agent('app.mod.AppAgent', {'bus': _BUS, 'broker': _BROKER}) is agent
    AppAgent.assert_called_once()

    assert init_agent('app.mod.AppAgent', {}) is agent


def _mock_process():
    proc = MagicMock()
    proc.is_alive.return_value = True
    proc.exitcode = None
    return proc


def _patch_agent(monkeypatch, side_effect):
    ''' Подмена init_agent на mock-агента, чей start() завершается заданным эффектом '''

    agent = MagicMock()
    agent.start = AsyncMock(side_effect=side_effect)
    agent.stop = AsyncMock()
    agent.healthcheck = AsyncMock(return_value=True)  # здоровый по умолчанию
    monkeypatch.setattr(
        'microagent.launcher.init_agent', Mock(return_value=agent))
    return agent


@pytest.fixture
def shm():
    ''' Shared memory block на один слот heartbeat-счётчика '''

    block = SharedMemory(create=True, size=HEARTBEAT_SLOT_SIZE)
    try:
        yield block
    finally:
        block.close()
        block.unlink()


def test_heartbeat_counter_tick_and_value(shm):
    # Counter пишет тики в свой слот, value() читает их обратно

    with HeartbeatCounter(shm.name, 0) as counter:
        assert counter.value() == 0

        counter.tick()
        counter.tick()
        assert counter.value() == 2
        assert int.from_bytes(shm.buf[:], 'big') == 2


def test_heartbeat_counter_slot_isolation():
    # Два counter'а в разных слотах не мешают друг другу

    monitor = HeartbeatMonitor(2)
    try:
        with HeartbeatCounter(monitor.shm_name, 0) as c0, \
                HeartbeatCounter(monitor.shm_name, 1) as c1:
            c1.tick()
            c1.tick()
            c0.tick()

            assert c0.value() == 1
            assert c1.value() == 2
    finally:
        monitor.close()
        monitor.unlink()


def test_heartbeat_counter_close_detaches(shm):
    # close() отвязывается от блока, но сегмент продолжает существовать

    counter = HeartbeatCounter(shm.name, 0)
    counter.tick()
    counter.close()

    # сегмент жив (unlink не вызывался) -- можно прицепиться снова
    with HeartbeatCounter(shm.name, 0) as counter2:
        assert counter2.value() == 1


def test_heartbeat_monitor_check_progress():
    # Тикающий агент -- check() False, время последнего биения обновляется

    monitor = HeartbeatMonitor(1)
    try:
        with HeartbeatCounter(monitor.shm_name, 0) as counter:
            assert monitor.check(0) is False

            counter.tick()
            assert monitor.check(0) is False
    finally:
        monitor.close()
        monitor.unlink()


def test_heartbeat_monitor_check_stalled(monkeypatch):
    # Счётчик не меняется дольше HEARTBEAT_TTL -> check() True

    now = time.monotonic  # захватываем реальную функцию до подмены
    monitor = HeartbeatMonitor(1)
    try:
        with HeartbeatCounter(monitor.shm_name, 0) as counter:
            counter.tick()
            assert monitor.check(0) is False

            # замораживаем время: TTL истёк, счётчик не менялся
            monkeypatch.setattr('microagent.launcher.time.monotonic',
                lambda: now() + HEARTBEAT_TTL + 1)
            assert monitor.check(0) is True
    finally:
        monitor.close()
        monitor.unlink()


def test_heartbeat_monitor_check_tolerates_short_stall(monkeypatch):
    # Счётчик не менялся, но меньше HEARTBEAT_TTL назад тикал -- это ок

    now = time.monotonic  # захватываем реальную функцию до подмены
    monitor = HeartbeatMonitor(1)
    try:
        with HeartbeatCounter(monitor.shm_name, 0) as counter:
            counter.tick()
            assert monitor.check(0) is False

            monkeypatch.setattr('microagent.launcher.time.monotonic',
                lambda: now() + HEARTBEAT_TTL - 1)
            assert monitor.check(0) is False
    finally:
        monitor.close()
        monitor.unlink()


def test_heartbeat_monitor_unlink_destroys_block():
    # unlink() уничтожает сегмент

    monitor = HeartbeatMonitor(1)
    shm_name = monitor.shm_name
    monitor.close()
    monitor.unlink()

    with pytest.raises(FileNotFoundError):
        HeartbeatCounter(shm_name, 0)


def test_heartbeat_counter_slot_out_of_bounds(shm):
    # Слот за границами блока отвергается при создании counter'а

    with pytest.raises(ValueError, match='out of block'):
        HeartbeatCounter(shm.name, 1)


def test_heartbeat_monitor_slot_out_of_bounds():
    # Слот за границами монитора отвергается в check()

    monitor = HeartbeatMonitor(1)
    try:
        with pytest.raises(ValueError, match='out of monitor'):
            monitor.check(1)
    finally:
        monitor.close()
        monitor.unlink()


def test_heartbeat_monitor_named_by_pid():
    # Блок именуется по pid мастера -- утечку после kill -9 можно найти в /dev/shm

    monitor = HeartbeatMonitor(1)
    shm_file = monitor.shm_name.lstrip('/')
    try:
        prefix = f'microagent-{os.getpid()}-'
        assert shm_file.startswith(prefix)  # случайный суффикс после pid
        assert len(shm_file[len(prefix):]) == 8  # hex-суффикс из token_hex(4)
        assert shm_file in os.listdir('/dev/shm')
    finally:
        monitor.close()
        monitor.unlink()

    assert shm_file not in os.listdir('/dev/shm')


def test_heartbeat_monitor_pid_reuse_no_collision():
    # Утечка под тем же pid (переиспользование pid) не мешает созданию нового блока

    leaked = SharedMemory(name=f'microagent-{os.getpid()}-deadbeef', create=True, size=8)
    leaked.close()  # без unlink -- имитируем утечку от убитого мастера

    monitor = HeartbeatMonitor(1)  # случайный суффикс -- коллизии нет
    try:
        assert monitor.shm_name != f'microagent-{os.getpid()}-deadbeef'
    finally:
        monitor.close()
        monitor.unlink()
        leaked.unlink()

    assert f'microagent-{os.getpid()}-deadbeef' not in os.listdir('/dev/shm')


async def test_run_agent_exit_code_on_interrupt(monkeypatch, shm):
    # Штатное прерывание (сигнал мастера) — выход с кодом 0

    agent = _patch_agent(monkeypatch, GroupInterrupt('TERM'))

    with pytest.raises(SystemExit) as exc_info:
        await _run_agent('agent1', 'app.mod.AppAgent', {}, shm.name, 0)

    assert exc_info.value.code == 0
    agent.stop.assert_awaited_once()


async def test_run_agent_exit_code_on_error(monkeypatch, shm):
    # Ошибка агента не должна глушиться SystemExit(0) — процесс обязан упасть с кодом 1

    agent = _patch_agent(monkeypatch, RuntimeError('boom'))

    with pytest.raises(SystemExit) as exc_info:
        await _run_agent('agent1', 'app.mod.AppAgent', {}, shm.name, 0)

    assert exc_info.value.code == 1
    agent.stop.assert_awaited_once()


async def test_run_agent_heartbeat(monkeypatch):
    # Агент тикает heartbeat-счётчиком в свой слот и не трогает чужие

    async def fake_start():
        await asyncio.sleep(.05)  # уступаем управление, чтобы heartbeat тикнул
        raise GroupInterrupt('INT')

    agent = MagicMock()
    agent.start = fake_start
    agent.stop = AsyncMock()
    agent.healthcheck = AsyncMock(return_value=True)
    monkeypatch.setattr(
        'microagent.launcher.init_agent', Mock(return_value=agent))

    monkeypatch.setattr('microagent.launcher.HEARTBEAT_PERIOD', .01)
    monitor = HeartbeatMonitor(2)
    try:
        with pytest.raises(SystemExit):
            await _run_agent('agent1', 'app.mod.AppAgent', {}, monitor.shm_name, 1)

        with HeartbeatCounter(monitor.shm_name, 1) as counter:
            assert counter.value() > 0

        with HeartbeatCounter(monitor.shm_name, 0) as counter:
            assert counter.value() == 0  # слот 0 не должен затрагиваться
    finally:
        monitor.close()
        monitor.unlink()


async def test_run_agent_heartbeat_canceled(monkeypatch, shm):
    # Heartbeat-таск отменяется при остановке агента -- счётчик замирает

    async def fake_start():
        await asyncio.sleep(.05)  # уступаем управление, чтобы heartbeat успел тикнуть
        raise GroupInterrupt('INT')

    agent = MagicMock()
    agent.start = fake_start
    agent.stop = AsyncMock()
    agent.healthcheck = AsyncMock(return_value=True)
    monkeypatch.setattr(
        'microagent.launcher.init_agent', Mock(return_value=agent))
    monkeypatch.setattr('microagent.launcher.HEARTBEAT_PERIOD', .01)

    with HeartbeatCounter(shm.name, 0) as counter:
        with pytest.raises(SystemExit):
            await _run_agent('agent1', 'app.mod.AppAgent', {}, shm.name, 0)

        assert counter.value() > 0

        await asyncio.sleep(.05)  # счётчик не должен расти после выхода
        frozen = counter.value()
        await asyncio.sleep(.05)
        assert counter.value() == frozen


async def test_run_agent_heartbeat_frozen_on_unhealthy(monkeypatch, shm):
    # healthcheck() -> False: тик не отправляется, счётчик замирает -- мастер засчитает stall

    async def fake_start():
        await asyncio.sleep(.1)  # за это время heartbeat успел бы тикнуть несколько раз
        raise GroupInterrupt('INT')

    agent = MagicMock()
    agent.start = fake_start
    agent.stop = AsyncMock()
    agent.healthcheck = AsyncMock(return_value=False)
    monkeypatch.setattr(
        'microagent.launcher.init_agent', Mock(return_value=agent))
    monkeypatch.setattr('microagent.launcher.HEARTBEAT_PERIOD', .01)

    with HeartbeatCounter(shm.name, 0) as counter:
        with pytest.raises(SystemExit):
            await _run_agent('agent1', 'app.mod.AppAgent', {}, shm.name, 0)

        assert counter.value() == 0  # ни одного тика -- агент нездоров


async def test_run_agent_heartbeat_frozen_on_healthcheck_error(monkeypatch, shm):
    # Упавший healthcheck() (исключение) тоже замораживает счётчик

    async def fake_start():
        await asyncio.sleep(.1)
        raise GroupInterrupt('INT')

    agent = MagicMock()
    agent.start = fake_start
    agent.stop = AsyncMock()
    agent.healthcheck = AsyncMock(side_effect=RuntimeError('check failed'))
    monkeypatch.setattr(
        'microagent.launcher.init_agent', Mock(return_value=agent))
    monkeypatch.setattr('microagent.launcher.HEARTBEAT_PERIOD', .01)

    with HeartbeatCounter(shm.name, 0) as counter:
        with pytest.raises(SystemExit):
            await _run_agent('agent1', 'app.mod.AppAgent', {}, shm.name, 0)

        assert counter.value() == 0  # ни одного тика после упавшего healthcheck


def test_check_failed_detects_dead_process():
    # Мёртвый процесс детектируется независимо от heartbeat

    manager = AgentsManager([])
    proc = _mock_process()
    proc.is_alive.return_value = False
    proc.exitcode = 1
    manager.processes = {123: (0, proc)}
    manager.monitor = None

    assert manager._check_failed() is True


def test_check_failed_detects_stalled_heartbeat():
    # Зависший, но живой процесс -- monitor.check() вернул stall

    manager = AgentsManager([])
    manager.processes = {123: (0, _mock_process())}
    manager.monitor = MagicMock()
    manager.monitor.check.return_value = True

    assert manager._check_failed() is True


def test_check_failed_ok_on_healthy_process():
    # Живой и тикающий агент -- группа здорова

    manager = AgentsManager([])
    manager.processes = {123: (0, _mock_process())}
    manager.monitor = MagicMock()
    manager.monitor.check.return_value = False

    assert manager._check_failed() is False


def test_manager_passes_heartbeat_args_to_process(monkeypatch):
    # Провод: мастер обязан передать shm_name и slot в каждый дочерний процесс

    manager = AgentsManager([
        ('agent1', ('app.mod.AppAgent1', {})),
        ('agent2', ('app.mod.AppAgent2', {})),
    ])

    created = []
    proc = _mock_process()
    proc.pid = 111

    def fake_process(target=None, name=None, args=None, daemon=None):
        created.append({'target': target, 'name': name, 'args': args, 'daemon': daemon})
        return proc

    monkeypatch.setattr(manager.mp_ctx, 'Process', fake_process)
    monkeypatch.setattr(AgentsManager, '_check_failed', lambda self: True)  # завершить цикл сразу

    real_close = AgentsManager.close

    def close_without_kill(self):
        # процессы не форкались -- выгружаем только shm
        if self.monitor:
            self.monitor.close()
            self.monitor.unlink()
            self.monitor = None

    AgentsManager.close = close_without_kill
    try:
        manager.start()
    finally:
        AgentsManager.close = real_close

    shm_name = manager.monitor.shm_name if manager.monitor else created[0]['args'][3]
    assert len(created) == 2  # noqa: PLR2004
    assert created[0]['args'] == ('agent1', 'app.mod.AppAgent1', {}, shm_name, 0)
    assert created[1]['args'] == ('agent2', 'app.mod.AppAgent2', {}, shm_name, 1)  # noqa: PLR2004
    assert created[0]['target'] is run_agent
    assert created[0]['daemon'] is True


def test_manager_creates_and_unlinks_monitor_shm(monkeypatch):
    # Мастер создаёт shm-блок мониторинга, close() выгружает сегмент

    manager = AgentsManager([('agent1', ('app.mod.AppAgent1', {}))])

    proc = _mock_process()
    proc.pid = 111
    monkeypatch.setattr(manager.mp_ctx, 'Process', Mock(return_value=proc))
    monkeypatch.setattr(AgentsManager, '_check_failed', lambda self: True)  # сразу завершить цикл

    # запоминаем имя создаваемого сегмента через перехват SharedMemory.__init__
    original_shm_init = SharedMemory.__init__
    captured = {}

    def capturing_init(self, *args, **kwargs):
        original_shm_init(self, *args, **kwargs)
        if kwargs.get('create'):
            captured['name'] = self.name

    monkeypatch.setattr(SharedMemory, '__init__', capturing_init)

    manager.start()  # завершится сразу через _check_failed -> close() -> unlink

    assert manager.monitor is None
    assert captured['name'].split('/')[-1] not in os.listdir('/dev/shm')


def test_graceful_stop_timeout_increased():
    # Graceful stop должен давать агенту время на agent.stop(), а не 1 секунду
    assert GRACEFUL_STOP_TIMEOUT > 1


def test_run_without_agents_rejected(monkeypatch, capsys):
    # marun без агентов в конфигах -- ошибка, а не запуск пустого супервизора

    monkeypatch.setattr('microagent.launcher.load_configuration', lambda module: iter([]))
    monkeypatch.setattr('sys.argv', ['marun', 'app.mod'])

    with pytest.raises(SystemExit) as exc_info:
        run()

    assert exc_info.value.code == 2  # argparse error code
    assert 'no agents found' in capsys.readouterr().err
