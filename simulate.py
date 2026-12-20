"""Run a discrete-event simulation with two dispatch rules on one batch."""
import argparse
import csv
from pathlib import Path
from controller import ROOT, STATIONS, Controller

WORK = ROOT/'working/jobs.csv'
OUT = ROOT/'outputs'


def write(path, records, fields=None):
    with path.open('w', encoding='utf-8', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=fields or list(records[0]))
        writer.writeheader()
        writer.writerows(records)


def schedule(run):
    return sorted(run.done, key=lambda j: (j['station'], j['start_min']))


def metrics(run):
    """Use a common observation window from time zero to final completion."""
    if run.mode != 'COMPLETE':
        raise ValueError('metrics require a complete batch')
    result = []
    for station in STATIONS + ['All stations']:
        total = station == 'All stations'
        rows = [j for j in run.done if total or j['station'] == station]
        queues = {}
        for snap in run.snapshots:
            if total or snap['station'] == station:
                t = snap['minute']
                queues[t] = queues.get(t, 0) + snap['waiting']
        busy = sum(j['process_min'] for j in rows)
        waits = [j['wait_min'] for j in rows]
        capacity = run.now * (len(STATIONS) if total else 1)
        result.append(dict(
            policy=run.policy, station=station, jobs=len(rows), busy_min=busy,
            utilization_pct=round(100*busy/capacity, 2),
            jobs_waited=sum(w > 0 for w in waits), total_wait_min=sum(waits),
            mean_wait_min=round(sum(waits)/len(rows), 3) if rows else '',
            max_wait_min=max(waits, default=''), peak_waiting=max(queues.values()),
            last_finish_min=max((j['finish_min'] for j in rows), default='')))
    return result


def generate(source, folder):
    priority = Controller().run(source)
    if priority.mode != 'COMPLETE':
        raise ValueError(f'{priority.mode} at {priority.now} min - {priority.reason}')
    fifo = Controller('fifo').run(source)
    if fifo.mode != 'COMPLETE':
        raise ValueError(fifo.reason)
    folder.mkdir(exist_ok=True, parents=True)
    write(folder/'schedule.csv', schedule(priority))
    write(folder/'events.csv', priority.events)
    write(folder/'queues.csv', priority.snapshots)
    write(folder/'fifo-schedule.csv', schedule(fifo))
    write(folder/'station-results.csv', metrics(priority) + metrics(fifo))
    return priority, fifo


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', type=Path, default=WORK)
    parser.add_argument('--out', type=Path)
    args = parser.parse_args()
    destination = args.out or (OUT if args.input == WORK else ROOT/'trial')
    try:
        runs = generate(args.input, destination)
    except (OSError, ValueError) as error:
        raise SystemExit(str(error))
    for run in runs:
        m = metrics(run)[-1]
        print(f"{run.policy.upper()} | {m['jobs']} jobs | finish {run.now} min | "
              f"total wait {m['total_wait_min']} min | peak waiting {m['peak_waiting']}")
