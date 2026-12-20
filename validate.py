"""Create the Task 3 results and fill the supplied validation template."""
import csv
import json
import tempfile
from collections import defaultdict
from pathlib import Path
from controller import Controller, ROOT, FIELDS, STATIONS, load_jobs
from simulate import OUT, WORK, generate, metrics, schedule, write


def read(path):
    with path.open(encoding='utf-8-sig', newline='') as f:
        return list(csv.DictReader(f))


def check_intervals(run):
    # Reconstruct occupation from the final schedule without reading the queue log.
    for t in range(run.now+1):
        for s in STATIONS:
            rows = [j for j in run.done if j['station'] == s]
            busy = [j for j in rows if j['start_min'] <= t < j['finish_min']]
            waiting = [j for j in rows if j['arrival_min'] <= t < j['start_min']]
            if len(busy)>1 or (waiting and not busy):
                return f'conflict at {s}, minute {t}'
            if busy and busy[0]['start_min'] == t:
                def key(j):
                    level = {'high':0,'medium':1,'low':2}[j['priority']] if run.policy=='priority' else 0
                    return level, j['arrival_min'], j['job_id']
                if min(busy+waiting,key=key) != busy[0]:
                    return f'wrong dispatch at {s}, minute {t}'
    return 'no conflicts'


def queue_area(run):
    # Queue lengths apply until the next event. No interpolation at finish time.
    by_time = defaultdict(int)
    for snap in run.snapshots:
        by_time[snap['minute']] += snap['waiting']
    times = sorted(by_time)
    return sum((b-a)*by_time[a] for a,b in zip(times,times[1:]))


def validate(tmp):
    src = ROOT/'inputs'
    previous = ROOT/'baseline'
    template = read(src/'validation-template.csv')
    raw = read(src/'practice-data.csv')
    run, fifo = generate(WORK, OUT)
    tests, lines = [], ['Warehouse workflow | synthetic practice data', '']
    def test(label, expected, observed, evidence):
        i = len(tests)
        row = template[i].copy() if i<len(template) else dict(test_id=f'T{i+1:02d}',test_case=label)
        tid = row['test_id']
        status = 'PASS' if str(observed)==str(expected) else 'FAIL'
        row.update(expected=expected, observed=observed, pass_fail=status,
                   evidence=f'test-log.txt [{tid}]')
        tests.append(row)
        lines.extend([f"[{tid}] {row['test_case']}", evidence, f'Expected  {expected}',
                      f'Observed  {observed}', status, ''])

    test('', 'COMPLETE, 24 jobs, minute 69', f'{run.mode}, {len(run.done)} jobs, minute {run.now}',
         'Working batch. See schedule.csv for the final completion of JOB-0018.')
    def reject(label, batch, reason, setup):
        file = tmp/'synthetic.csv'
        if batch is not None:
            write(file,batch,FIELDS)
        else:
            file = tmp/'missing.csv'
        r = Controller().run(file)
        starts = sum(e['event']=='START' for e in r.log)
        locks = sum(r.state[s]=='HALTED' for s in STATIONS)
        test(label, f'SAFE_STOP, {reason}, 0 starts, 5 locks',
             f'{r.mode}, {r.reason}, {starts} starts, {locks} locks',
             'Synthetic case. '+setup+'\nFinal transition: '+str(r.log[-1]))
    reject('', [], 'empty input', 'Headers only.')
    reject('',raw[:-1]+[dict(raw[-1],process_min='0')], 'row 25 invalid process_min',
           'The last job has zero processing time. Reject even the valid prefix.')
    reject('Missing file',None,'missing input','Use an absent path.')
    reject('Blank priority',[dict(raw[0],priority='')],'row 2 missing priority','Remove priority from the first job.')
    reject('Duplicate ID',raw[:1]*2,'row 3 duplicate job_id','Repeat the first record.')
    reject('Unlisted station',[dict(raw[0],station='Station 6')],'row 2 invalid station','Use Station 6.')
    reject('Negative arrival',[dict(raw[0],arrival_min='-1')],'row 2 invalid arrival_min','First arrival at -1.')
    test('Task 2 regression', 'match', 'match' if (
        read(OUT/'schedule.csv')==read(previous/'schedule.csv') and
        [{k:str(v) for k,v in e.items()} for e in run.log]==read(previous/'normal-trace.csv')) else 'mismatch',
        'Compare every schedule field and every controller transition with baseline/.')
    test('Input agreement',True, WORK.read_bytes()==(src/'practice-data.csv').read_bytes()
         and load_jobs(WORK)==json.loads((src/'mock-input.json').read_text(encoding='utf-8')),
         'Verify the working copy byte for byte and compare typed records with the JSON.')
    by_job = defaultdict(list)
    for e in run.events:
        by_job[e['job_id']].append(e['event'])
    test('Lifecycle', '24 jobs, 72 events, 0 ordering errors',
         f"{len(by_job)} jobs, {len(run.events)} events, "+
         str(sum(events!=['ARRIVE','START','FINISH'] for events in by_job.values()))+' ordering errors',
         'Group events.csv by identifier, preserving the recorded order.')
    for r in (run,fifo):
        test('Capacity and order / '+r.policy,'no conflicts',check_intervals(r),
             'Recheck each station at every minute against its schedule, including simultaneous arrivals.')
    test('Queue accounting', '33 and 32 job-minutes',
         f'{queue_area(run)} and {queue_area(fifo)} job-minutes',
         'Integrate post-dispatch queue lengths over elapsed time for priority and FIFO.')
    snap = next(s for s in run.snapshots if s['minute']==44 and s['station']=='Station 2')
    test('Station 2 queue at 44','JOB-0012 JOB-0007',snap['queue'],str(snap))
    def starts(r):
        return {j['job_id']:j['start_min'] for j in r.done}
    x,y = starts(run),starts(fifo)
    test('Policy change', 'JOB-0007 53/46, JOB-0012 46/52',
         ', '.join(f'{k} {x[k]}/{y[k]}' for k in sorted(x) if x[k]!=y[k]),
         'Compare changed start times as priority/FIFO in minutes.')
    test('Priority metrics', '135, 33, 7, 9, 2, 39.13',
         ', '.join(str(metrics(run)[-1][k]) for k in ['busy_min','total_wait_min','jobs_waited',
                    'max_wait_min','peak_waiting','utilization_pct']),
         'Busy minutes, wait minutes, delayed jobs, longest wait, peak queue and percent utilization.')
    test('FIFO metrics', '69, 32, 8', f"{fifo.now}, {metrics(fifo)[-1]['total_wait_min']}, {metrics(fifo)[-1]['max_wait_min']}",
         'Final minute, sum of waits and maximum wait for the FIFO comparison.')
    case = tmp/'tie.csv'
    fixture = [dict(job_id=k,station='Station 1',arrival_min=a,process_min=d,priority=p)
               for k,a,d,p in [('Z',0,4,'low'),('D',1,1,'medium'),('B',4,1,'high'),('A',4,1,'high')]]
    write(case,fixture)
    test('Simultaneous release and arrival','Z@0 A@4 B@5 D@6',
         ' '.join(f"{j['job_id']}@{j['start_min']}" for j in Controller().run(case).done),
         'Synthetic jobs. @ denotes start minute.\n'+json.dumps(fixture,indent=2))
    stopped = Controller().run(WORK,45)
    test('Task 2 stop behavior','SAFE_STOP at 45 min, 14 complete, 2 interrupted, 2 queued, 6 pending',
         stopped.summary(),'Synthetic stop request at minute 45. Interrupted work: '+str(stopped.interrupted))
    write(tmp/'reverse.csv',raw[::-1])
    test('Row order independence',True,
         all(schedule(Controller(r.policy).run(tmp/'reverse.csv'))==schedule(r) for r in (run,fifo)),
         'Reverse the practice rows. Both policies must preserve their original schedules.')
    write(OUT/'validation-results.csv',tests)
    (OUT/'test-log.txt').write_text('\n'.join(lines),encoding='utf-8')
    failed = [r['test_id'] for r in tests if r['pass_fail']!='PASS']
    if failed:
        raise SystemExit('Failed checks '+str(failed))
    print(f'{len(tests)}/{len(tests)} checks passed')


if __name__=='__main__':
    with tempfile.TemporaryDirectory() as tmp:
        validate(Path(tmp))
