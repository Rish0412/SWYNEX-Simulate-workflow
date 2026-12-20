# Task 3 · Simulate a warehouse workflow

This Python discrete-event simulation follows 24 synthetic jobs across five stations. It extends the Task 2 controller with arrival events, queue snapshots, utilization and a second dispatch policy. Both policies finish at minute 69, but priority scheduling saves the high-priority job at Station 2 six minutes of waiting.

[Two-page report](Warehouse-Workflow.pdf) · [26-second silent demo](Warehouse-Workflow-Demo.mp4) · [Simulation](simulate.py) · [Validation evidence](outputs/validation-results.csv)

## Run locally

Extract the entire project. Open a terminal in the directory containing this README. Use Python 3.9 or newer. The reference run used Python 3.12.16. The simulation and tests use only the standard library.

```sh
python simulate.py
python validate.py
```

On Windows, use `py` in place of `python` if needed. On Linux or macOS, use `python3`. The first command generates the two schedules, baseline job events, queue snapshots and station metrics. The second runs both scenarios again, writes the completed validation template and log, and exits with a nonzero status on failure. Expect **21/21 checks passed** with the supplied files. The PDF and video show the reference run and remain unchanged.

To try a separate synthetic batch, use `python simulate.py --input my-jobs.csv --out trial`. The input must use the same headers. An invalid batch stops before dispatch, returns a nonzero status and writes no new results. Older output files may still exist.

## From input to output

1. The [original practice data](inputs/practice-data.csv), [dictionary](inputs/data-dictionary.csv), [mock JSON](inputs/mock-input.json) and [validation template](inputs/validation-template.csv) retain their original contents. The duplicate download suffix was removed from each filename. The [working copy](working/jobs.csv) is identical to the practice CSV. The JSON describes the same jobs and is used only for comparison.
2. [controller.py](controller.py) extends the previous task’s state machine. It checks the entire batch before admission and preserves the stop behavior. The [Task 2 schedule](baseline/schedule.csv) and [controller trace](baseline/normal-trace.csv) are independent reference outputs used in validation. The simulator makes its decisions using the input jobs.
3. [simulate.py](simulate.py) runs each policy separately. The clock starts at zero and jumps to the next arrival or completion. At each time, release completed jobs, check for a simulated stop, admit all simultaneous arrivals and dispatch eligible jobs to idle stations. Record queue lengths after dispatch. End when all work is finished.
4. [validate.py](validate.py) records expected and observed results with the supplied column layout and original T01–T03 case names. The [log](outputs/test-log.txt) includes test IDs and evidence. Additional fixtures are synthetic and temporary. T02 uses a header-only file. T03 changes the last processing duration to zero. Both cases halt all stations before a single job starts.

## Fields and model assumptions

| Input | Meaning and constraint |
| --- | --- |
| job_id | Unique nonblank text, preserved as supplied |
| station | A single assigned station, Station 1 through Station 5 |
| arrival_min | Whole minutes from zero, at least 0 |
| process_min | Whole service minutes, at least 1 |
| priority | high, medium or low |

Missing values cause rejection. There are five independent stations, each with one processing slot and unlimited waiting space. Service runs uninterrupted in both scenarios. A finish at minute 46 frees the slot for a new start at minute 46. The same station cannot process two jobs at once.

- **Priority** follows Task 2. Highest priority goes first, then earlier arrival, then ascending text ID.
- **FIFO** is an extra comparison. Earlier arrival goes first, then ascending text ID for simultaneous arrivals. It ignores priority. This makes the tie deterministic even when the source rows are reversed.

## Results and interpretation

| Measure | Priority | FIFO |
| --- | ---: | ---: |
| Jobs completed | 24 | 24 |
| Final completion minute | 69 | 69 |
| Jobs that waited | 7 | 7 |
| Sum of waiting times (min) | 33 | 32 |
| Mean wait across all jobs (min) | 1.375 | 1.333 |
| Longest wait (min) | 9 | 8 |
| Peak number waiting | 2 | 2 |
| Overall utilization | 39.13% | 39.13% |

Compare the [priority schedule](outputs/schedule.csv) with the [FIFO schedule](outputs/fifo-schedule.csv). At Station 2, JOB-0012 and JOB-0007 both arrive at minute 44. The current job finishes at 46. Priority starts JOB-0012 at 46 and JOB-0007 at 53. FIFO starts JOB-0007 at 46 and JOB-0012 at 52. FIFO saves one minute of combined waiting but delays the high-priority job by six minutes. Station 3 still finishes last in both runs.

- The [event log](outputs/events.csv) records ARRIVE, START and FINISH for every job in the priority run. Order within simultaneous arrivals does not determine dispatch.
- The [queue history](outputs/queues.csv) has five rows per observation time, including minute zero. It records the active job, queue in service order and completions by station. A queue excludes the active job. At minute 44, Station 2 has two waiting jobs. Each snapshot applies until the next event.
- The [station results](outputs/station-results.csv) show both policies. Wait is start minus arrival. Mean wait includes zeros. Overall utilization is 135 busy station-minutes divided by 345 available station-minutes (5 × 69). Overall peak queue is the largest simultaneous number waiting across all stations.
- Test T14 independently totals each queue length multiplied by its duration. T19 checks a completion and two arrivals at the same instant. T20 tests a synthetic stop at minute 45. T21 reverses input order and checks both schedules.

## Limits

This deterministic practice batch excludes travel, setup, equipment failures, shifts and physical queue capacity. The comparison depends on how simultaneous arrivals are ordered. It cannot establish which rule is best for a real warehouse.
