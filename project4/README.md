# Door-access event pipeline

**Author:** Wilson Fredbeck
**DS 3022 Data Project 4, Fall 2026**

## How to run

From a fresh clone, with four terminals. Do the clone and venv steps below once, in Terminal 3. Then in every other terminal run `cd ds3022-events && source .venv/bin/activate` first.

```bash
git clone https://github.com/wilsonfredbeck7/ds3022-events.git
cd ds3022-events
python3 -m venv .venv && source .venv/bin/activate
pip install boto3 chalice "moto[server]" pytest

# Terminal 2: the AWS emulator (leave running)
moto_server -p 9324

# Terminal 3: create the bucket, tables and queues
cd project4
python kit/stack.py create

# Terminal 4: the Lambda (leave running)
cd project4 && python kit/local_lambda.py

# Terminal 1: the API (leave running)
cd project4/access-events && chalice local --stage local --port 8000

# Terminal 3: upload reader files, run the check and the tests
python kit/doors.py normal --files 3
python kit/check_project.py
cd access-events && python -m pytest -q
```

The emulator keeps everything in memory. If Terminal 2 stops, restart all four terminals and run `python kit/stack.py create` again.

## Architecture

```
badge readers (kit/doors.py)
        │  upload uploads/<BLDG>-<door>/<time>-<id>.json
        ▼
S3 bucket  ds3022-access-events
        │  s3:ObjectCreated:*, suffix .json  (.txt files are ignored)
        ▼
Lambda  on_file()   (access-events/app.py)
        │  validate.split(): rules R1-R6 → valid / rejected
        ├──► DynamoDB table  access    3 items per valid event (P1, P2, P3)
        └──► DynamoDB table  file_log  1 row per file (status, valid, rejected, reasons)
                    ▲
Chalice API (chalice local, port 8000)
   GET /buildings/{code}/access?date=   GET /buildings/{code}/after-hours?date=
   GET /users/{user}/access?limit=      GET /events/{event_id}     GET /files

Error path:
on_file raises (e.g. table missing) → retry after ~10 s → retry → 3rd failure
        → GAVE UP → dead-letter queue  access-file-dlq
        → fix the cause → python kit/redrive.py --go → on_file runs again
```

## Data model

One table, `access`, with a generic key (`PK`, `SK`). Each valid event is written as three items, one per access pattern (`chalicelib/model.py`, `items_for`, lines 22-30). A second table, `file_log` (key `file_key`), has one row per uploaded file.

| Pattern | Table | Partition key | Sort key | Operation |
|---|---|---|---|---|
| P1 building + day | access | `BLDG#<code>#<YYYY-MM-DD>` | `<access_time>#<event_id>` | Query |
| P2 user, newest first | access | `USER#<user_identity>` | `<access_time>#<event_id>` | Query, `ScanIndexForward=False`, `Limit` |
| P3 one event | access | `EVENT#<event_id>` | `EVENT` | GetItem |

Example: one swipe from my C1 run, stored as its P1 item:

```json
{
  "PK": "BLDG#D04#2026-12-02",
  "SK": "2026-12-02T14:26:59Z#D04-57-20261202142659-5829",
  "event_id": "D04-57-20261202142659-5829",
  "building_code": "D04",
  "building_door_id": "57",
  "user_identity": "kul7d",
  "access_time": "2026-12-02T14:26:59Z",
  "result": "granted"
}
```

The P2 item has `PK = USER#kul7d` and the same `SK`. The P3 item has `PK = EVENT#D04-57-20261202142659-5829` and `SK = EVENT`.

## Design decisions

1. **Keys.** Each access pattern gets its own partition key, so every route is a single Query or GetItem and never a Scan. Building + day and user both sort by `access_time#event_id`, so results come back in time order (P2 reads backwards for newest first). The cost is three writes per event instead of one, which is fine because events are written once and read many times. The starting key (`event_key` + `access_time`) only let you look up one event, so "all swipes in D04 on 2 Dec" or "a user's latest swipes" would have needed a Scan of the whole table. In Session 1 I only had the starting key, which is why I moved to one key per access pattern.
2. **Hot partitions.** At 08:30 on a Monday the busiest partition is the building + day item of the busiest building (e.g. `BLDG#A01#<date>`), because everyone entering that building that day writes to the same partition. With 100 times more readers I would spread it out by adding a suffix to the partition key (e.g. `BLDG#A01#<date>#<door>` or a hash bucket 0-9) and query all the suffixes in parallel.
3. **Idempotency.** Two events are the same when they have the same `event_id` and `access_time`, because those values build the keys (`model.py` line 24). Writing the same event again creates the same `PK`/`SK`, so `put_item` overwrites it instead of adding a copy (`app.py` lines 38-41). A re-uploaded file rewrites the same 3 items per event and replaces its single `file_log` row (keyed by file name, `app.py` line 50). A reader retry and an event repeated inside one file also produce the same keys, and `batch_writer(overwrite_by_pkeys=["PK","SK"])` removes the duplicate inside a batch. In C1 the D04 count stayed at 11 after uploading the same file twice.
4. **Data errors vs infrastructure errors.** Bad data is the reader's fault and retrying will not fix it, so it is recorded and returned: bad events are rejected with a reason (rules R1-R6), and a file that is not JSON is logged as `rejected`. Infrastructure errors are temporary or fixable, so `on_file` lets them raise, which triggers the retries and finally the dead-letter queue. Data example: the check's file f3 (6 good + 6 bad events) was logged as `partial`, valid 6, rejected 6, and the non-JSON file f4 as `rejected`. Infrastructure example: in C4 the misspelled table name caused `ResourceNotFoundException`. Both files were retried 3 times, sent to `access-file-dlq`, then stored after the fix and redrive.
5. **Time.** All times are converted to UTC before storing (`validate.to_utc`), so the building + day key and the after-hours rule (22:00-06:00 UTC) mean the same thing whatever time zone a reader sends. An event at `00:30+01:00` is `23:30Z` on the previous day, so it is stored under the previous day's partition. Times without a time zone are rejected (R5). A late event (card C6) is filed by its own `access_time`, not by when it arrived, so it lands on the correct day.
6. **Cost and limits.** 1 million events a day in files of 50 is 20,000 files a day, so about 600,000 Lambda invocations a month. At $0.20 per million requests plus $0.0000166667 per GB-second (128 MB, about 50 ms each, so about 3,750 GB-s), that is roughly $0.18 a month, and it fits inside the free tier (1 million requests and 400,000 GB-s a month). DynamoDB costs more: my design writes 3 items per event, so 3 million writes a day or 90 million a month. At $0.625 per million on-demand write request units that is about $56 a month, plus about $0.40 for the 600,000 file_log rows. I would stop using Lambda if events arrived as one steady high-volume stream instead of files, because then an always-on consumer (or Kinesis) would be cheaper and simpler. Prices: https://aws.amazon.com/lambda/pricing/ and https://aws.amazon.com/dynamodb/pricing/on-demand/ (us-east-1, checked 3 Dec 2026).

## Chaos round

| Card | Prediction | What I did | Numbers before → after | Explanation |
|---|---|---|---|---|
| C1 Same file twice | No duplicate swipes; the file log keeps one row. | Uploaded `uploads/D04-57/20261202T152653-f61b.json` (11 events), then uploaded it again with `doors.py again`. | D04 count on 2026-12-02: 11 → 11. `/files` rows: 6 → 6. `processed_at`: 15:26:53 → 17:42:35 UTC. REPORT lines: 1 → 2. | The Lambda did run twice, but each event's keys come from its own data (`model.py` line 24), so `put_item` (`app.py` line 41) overwrote the same items. `file_log` is keyed by the file name (`app.py` line 50), so its row was replaced with a newer time. |
| C4 Broken config, DLQ, redrive | `ResourceNotFoundException`, 3 attempts ~10 s apart, then GAVE UP for both files; after the fix and redrive, 2 REPORT ok. | Changed `ACCESS_TABLE` to `acess` in `.chalice/config.json` (local stage), uploaded 2 files, ran `redrive.py`, fixed the name, restarted the Lambda, ran `redrive.py --go`. | Attempts at 18:45:35, :45, :55 for A01-66 and G07-22 → 2 files in `access-file-dlq` → after redrive: "Moved 2. Left in access-file-dlq: 0", A01-66 valid 10, G07-22 valid 11, rejected 0. | The table lookup at `app.py` line 38 failed, which is an infrastructure error, so `on_file` raised. The runtime retried, then moved the event to the DLQ instead of losing it. After the fix, the redrive processed both files normally. |
| C2 A reader retries | `/files` gets one new row (new file name), but the D04 count stays the same because the swipes are the same. | `doors.py retry uploads/D04-57/20261202T152653-f61b.json`, which re-sent the same 11 events as `uploads/D04-57/20261203T131918-cf11.json`. | D04 count on 2026-12-02: 11 → 11. `/files` rows: 8 → 9 (new row `cf11`, `ok`, valid 11). | `file_log` is keyed by the file name (`app.py` line 50), and the name was new, so it got a new row. The event keys are built from `access_time` and `event_id` (`model.py` line 24), which did not change, so `put_item` overwrote the same 33 items instead of adding new ones. |

![Lambda terminal during card C4](docs/c4.png)

## API

Taken from my running API (`chalice local`, port 8000). Responses shortened.

```
GET /buildings/D04/access?date=2026-12-02
{"building_code":"D04","date":"2026-12-02","count":11,"events":[{"event_id":"D04-57-20261202142659-5829","building_code":"D04","building_door_id":"57","user_identity":"kul7d","access_time":"2026-12-02T14:26:59Z","result":"granted"}, ...]}

GET /buildings/J10/after-hours?date=2026-11-02
{"building_code":"J10","date":"2026-11-02","count":2,"events":[{"event_id":"J10-11-20261102013000-c000","user_identity":"chk1a","access_time":"2026-11-02T01:30:00Z","result":"granted"},{"event_id":"J10-11-20261102231000-c009","user_identity":"chk1a","access_time":"2026-11-02T23:10:00Z","result":"granted"}]}

GET /users/kul7d/access?limit=3
{"user_identity":"kul7d","count":1,"events":[{"event_id":"D04-57-20261202142659-5829","building_code":"D04","access_time":"2026-12-02T14:26:59Z","result":"granted"}]}

GET /events/D04-57-20261202142659-5829
{"event_id":"D04-57-20261202142659-5829","building_code":"D04","building_door_id":"57","user_identity":"kul7d","access_time":"2026-12-02T14:26:59Z","result":"granted"}

GET /files
[{"file_key":"uploads/D04-57/20261203T131918-cf11.json","processed_at":"2026-12-03T13:19:18+00:00","status":"ok","valid":11,"rejected":0,"reasons":[]}, ...]
```

## Tests

Run with `cd access-events && python -m pytest -q`. There are 14 tests, all passing (`check_project.py` confirms this, see the screenshot below).

- `test_good_file_then_building_route`: a good file is stored and returned by building + day.
- `test_same_file_twice_and_duplicate_inside_file`: idempotency, with no duplicates.
- `test_user_route_newest_first`: P2 returns the newest swipes first.
- `test_event_route_and_404`: P3 returns one event, and an unknown id gives 404.
- `test_after_hours`: only granted entries between 22:00 and 06:00 UTC.
- `test_broken_json_is_rejected_not_raised`: a non-JSON file is a data error, logged and not raised.
- `test_missing_date_is_400`: the building route needs `?date=`.
- `test_rules` (7 cases): one bad event for each rule R1-R6.

**Failing on purpose:** I changed `chalicelib/validate.py` line 30 (rule R3) from `not 10 <= int(door) <= 69` to `not 1 <= int(door) <= 69`. pytest gave **1 failed, 13 passed**. `test_rules[change2-R3]` (door `"7"`) failed with `AttributeError: 'NoneType' object has no attribute 'startswith'`, because door 7 was now accepted, so `check()` returned no reason. I changed the line back and got 14 passed again.

![check_project.py output](docs/check.png)

## Reflection

Before this project I did not realize you could automate a whole pipeline like this. I thought it was very cool how a file lands in the bucket and the function wakes up by itself, checks every swipe and stores it, and the API can answer right away. I now see how useful this is for data that arrives all day in small pieces, like door readers. The chaos round taught me the most. In C4 I broke the table name on purpose, and instead of losing the files, the system retried three times and parked them in the dead letter queue until I fixed it and sent them back. C1 and C2 showed me why the keys matter when it uploaded the same swipes again changed nothing because they overwrote themselves. Compared with Project 2 and Project 3, where I ran the pipeline myself as a batch, I would choose a batch job for big scheduled loads like a nightly report, and this event driven style when data keeps arriving and people need answers quickly.

## Acknowledgements

- Given code: `chalicelib/model.py`, `chalicelib/validate.py`, `app.py` and the tests come from the course code pack (30 Nov). The `kit/` scripts come from the Project 4 kit.
- I used Claude (Anthropic) as a guide through this project when I was confused with certain steps or had an error, and it got me back on track. I ran every command myself, comparing every number with my own terminal and browser output, and rewriting the explanations so I can defend them.
