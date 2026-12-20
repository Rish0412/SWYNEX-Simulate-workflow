"""Task 2 state machine extended with queue policies, arrival events and snapshots."""
import csv
from pathlib import Path

ROOT = Path(__file__).resolve().parent
FIELDS = ['job_id', 'station', 'arrival_min', 'process_min', 'priority']
STATIONS = [f'Station {i}' for i in range(1, 6)]
PRIORITY = ['high', 'medium', 'low']
EDGES = {
    ('CHECKING', 'VALID'): 'RUNNING',
    ('CHECKING', 'REJECT'): 'SAFE_STOP',
    ('RUNNING', 'STOP'): 'SAFE_STOP',
    ('RUNNING', 'DRAINED'): 'COMPLETE',
    ('IDLE', 'START'): 'BUSY',
    ('BUSY', 'FINISH'): 'IDLE',
    ('IDLE', 'LOCK'): 'HALTED',
    ('BUSY', 'LOCK'): 'HALTED',
}


def load_jobs(path):
    """Read a whole batch before admitting any job."""
    with path.open(encoding='utf-8-sig', newline='') as stream:
        data = csv.DictReader(stream, strict=True)
        if data.fieldnames is None:
            raise ValueError('empty input')
        if sorted(data.fieldnames) != sorted(FIELDS):
            raise ValueError('invalid columns')
        jobs = []
        seen = set()
        for i, row in enumerate(data, 2):
            if None in row:
                raise ValueError(f'row {i} extra fields')
            for key in FIELDS:
                if not row[key] or not row[key].strip():
                    raise ValueError(f'row {i} missing {key}')
            if row['job_id'] in seen:
                raise ValueError(f'row {i} duplicate job_id')
            seen.add(row['job_id'])
            if row['station'] not in STATIONS:
                raise ValueError(f'row {i} invalid station')
            if row['priority'] not in PRIORITY:
                raise ValueError(f'row {i} invalid priority')
            for key, floor in [('arrival_min', 0), ('process_min', 1)]:
                value = row[key]
                if not value.isascii() or not value.isdecimal() or int(value) < floor:
                    raise ValueError(f'row {i} invalid {key}')
                row[key] = int(value)
            jobs.append(row)
        if not jobs:
            raise ValueError('empty input')
        return jobs


def rank(j):
    return PRIORITY.index(j['priority']), j['arrival_min'], j['job_id']


class Controller:
    """One controller per run. Terminal states have no outgoing transitions."""
    def __init__(self, policy='priority'):
        if policy not in ('priority', 'fifo'):
            raise ValueError('unknown dispatch policy')
        self.policy = policy
        self.events = []
        self.snapshots = []
        self.state = {'Controller': 'CHECKING', **dict.fromkeys(STATIONS, 'IDLE')}
        self.now = 0
        self.log = []
        self.done = []
        self.future = []
        self.queues = {s: [] for s in STATIONS}
        self.active = {}
        self.interrupted = {}
        self.reason = ''

    @property
    def mode(self):
        return self.state['Controller']

    def order(self, j):
        if self.policy == 'fifo':
            return j['arrival_min'], j['job_id']
        return rank(j)

    def record(self, event, j):
        self.events.append(dict(minute=self.now, event=event, station=j['station'],
                                job_id=j['job_id'], priority=j['priority']))

    def snapshot(self):
        # Observe only after all simultaneous arrivals and dispatches are settled.
        for s, queue in self.queues.items():
            waiting = sorted(queue, key=self.order)
            self.snapshots.append(dict(
                minute=self.now, station=s, state=self.state[s],
                active_job=self.active.get(s, {}).get('job_id', ''),
                waiting=len(waiting), queue=' '.join(j['job_id'] for j in waiting),
                completed=sum(j['station'] == s for j in self.done)))

    def change(self, unit, event, job='', note=''):
        before = self.state[unit]
        after = EDGES[before, event]
        self.state[unit] = after
        self.log.append(dict(minute=self.now, unit=unit, before=before, event=event,
                             after=after, job_id=job, detail=note))

    def stop(self, reason):
        """Lock all stations, preserving interrupted work separately from completions."""
        self.reason = reason
        for s in STATIONS:
            job = self.active.pop(s, None)
            if job:
                self.interrupted[s] = (job['job_id'], job['finish_min'] - self.now)
            self.change(s, 'LOCK', job['job_id'] if job else '',
                        f"{job['finish_min'] - self.now} min left" if job else 'no active job')
        self.snapshot()
        self.change('Controller', 'REJECT' if self.mode == 'CHECKING' else 'STOP', note=reason)
        return self

    def run(self, path, stop_at=None):
        if self.mode != 'CHECKING':
            raise RuntimeError('terminal state requires a new run')
        if stop_at is not None and (type(stop_at) is not int or stop_at < 0):
            return self.stop('invalid stop minute')
        try:
            self.future = load_jobs(path)
        except FileNotFoundError:
            return self.stop('missing input')
        except (OSError, csv.Error, UnicodeError):
            return self.stop('unreadable input')
        except ValueError as exc:
            return self.stop(str(exc))
        self.change('Controller', 'VALID', note=f'{len(self.future)} jobs accepted')
        while self.mode == 'RUNNING':
            # Close [start, finish) intervals first. Stop then takes precedence
            # over new arrivals, dispatch and the normal completion signal.
            for s, j in list(self.active.items()):
                if j['finish_min'] == self.now:
                    self.record('FINISH', j)
                    self.done.append(self.active.pop(s))
                    self.change(s, 'FINISH', j['job_id'])
            if self.now == stop_at:
                return self.stop('simulated stop request')
            for j in self.future[:]:
                if j['arrival_min'] == self.now:
                    self.record('ARRIVE', j)
                    self.queues[j['station']].append(j)
                    self.future.remove(j)
            for s, queue in self.queues.items():
                if queue and self.state[s] == 'IDLE':
                    j = min(queue, key=self.order)
                    queue.remove(j)
                    self.active[s] = dict(j, start_min=self.now,
                                          finish_min=self.now + j['process_min'],
                                          wait_min=self.now - j['arrival_min'])
                    self.record('START', j)
                    self.change(s, 'START', j['job_id'], j['priority'])
            self.snapshot()
            upcoming = [j['arrival_min'] for j in self.future]
            upcoming.extend(j['finish_min'] for j in self.active.values())
            if not upcoming:
                self.change('Controller', 'DRAINED', note=f'{len(self.done)} jobs finished')
                return self
            if stop_at is not None:
                upcoming.append(stop_at)
            self.now = min(upcoming)

    def summary(self):
        return (f'{self.mode} at {self.now} min, {len(self.done)} complete, '
                f'{len(self.interrupted)} interrupted, '
                f'{sum(map(len,self.queues.values()))} queued, {len(self.future)} pending')
