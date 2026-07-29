# Operator Reference

An operator defines what a task does when it runs. Each task in a DAG has exactly one `operator` field.

---

## Shell

Runs a shell command. Template variables are expanded before execution.

```yaml
- task_id: transform
  operator: shell
  config:
    command: "python transform.py --date {{ ds }} --run {{ run_id }}"
```

**Config keys:**

| Key | Type | Required | Description |
|---|---|---|---|
| `command` | string | Yes | Shell command to execute. Passed to `sh -c`. |

**Behavior:**
- Exit code 0 → `success`
- Non-zero exit code → `failed` (retried if retries remain)
- stdout and stderr are captured and streamed to the log viewer
- The task's `execution_timeout` is enforced; exceeding it sends SIGKILL and transitions to `failed`

**Template expansion:** all template variables (see [Templates](#templates)) are expanded in `command` before execution.

---

## HTTP

Makes an HTTP request. The response body is pushed to XCom under key `response`.

```yaml
- task_id: extract_users
  operator: http
  config:
    url: "https://api.example.com/users?date={{ ds }}"
    method: GET
    headers:
      Authorization: "Bearer {{ xcom('auth_task', 'token') }}"
    timeout: "30s"
```

**Config keys:**

| Key | Type | Default | Description |
|---|---|---|---|
| `url` | string | Required | Target URL. Template-expanded. |
| `method` | string | `GET` | HTTP method. |
| `headers` | map | `{}` | Additional request headers. Values are template-expanded. |
| `body` | string | — | Request body. Template-expanded. |
| `timeout` | duration | `30s` | Request timeout. |
| `success_codes` | []int | `[200-299]` | HTTP status codes treated as success. |

**Behavior:**
- Status code in `success_codes` → `success`, response body pushed to XCom `response`
- Other status codes → `failed`
- Network errors, timeouts → `failed`

---

## Python

Executes a Python script or inline code as a subprocess. JSON written to stdout is parsed and pushed to XCom.

```yaml
- task_id: compute_metrics
  operator: python
  config:
    script: "scripts/compute_metrics.py"
    args: ["--date", "{{ ds }}"]
```

```yaml
- task_id: validate
  operator: python
  config:
    code: |
      import json, sys
      result = {"pass_rate": 0.97, "row_count": 4821}
      print(json.dumps(result))
```

**Config keys:**

| Key | Type | Description |
|---|---|---|
| `script` | string | Path to a `.py` file (relative to DAG dir). Mutually exclusive with `code`. |
| `code` | string | Inline Python code. |
| `args` | []string | Arguments appended to the Python invocation. Template-expanded. |
| `python` | string | Python interpreter path. Defaults to `python3`. |

**Behavior:**
- JSON printed to stdout is parsed and pushed to XCom (each top-level key becomes a separate XCom entry)
- Exit code 0 → `success`
- Non-zero exit code → `failed`
- stdout and stderr are streamed to logs concurrently (race-safe)

---

## Sensor

Polls a condition until it becomes true or the timeout expires.

```yaml
- task_id: wait_for_upload
  operator: sensor
  config:
    type: file
    path: "/data/uploads/{{ ds_nodash }}.csv"
    poke_interval: "30s"
    timeout: "4h"
    mode: reschedule
```

**Config keys:**

| Key | Type | Default | Description |
|---|---|---|---|
| `type` | string | Required | Sensor type: `file`, `http`, or `xcom`. |
| `poke_interval` | duration | `30s` | How often to check the condition. |
| `timeout` | duration | `1h` | Maximum time to wait before failing. |
| `mode` | string | `poke` | `poke` (holds worker slot) or `reschedule` (releases slot between pokes). |

**Sensor types:**

| Type | Additional config | Condition |
|---|---|---|
| `file` | `path` (string) | File exists at `path` |
| `http` | `url`, `method`, `success_codes` | HTTP response in `success_codes` |
| `xcom` | `dag_id`, `run_id`, `task_id`, `key` | XCom entry exists for given coordinates |

**Mode comparison:**

| Mode | Worker slot | Suitable for |
|---|---|---|
| `poke` | Held during entire wait | Short waits (< 5 minutes) |
| `reschedule` | Released between pokes | Long waits; preferred for most sensors |

In `reschedule` mode, the operator returns `up_for_reschedule`. The scheduler transitions the task back to `scheduled` after `poke_interval` has elapsed, freeing the worker slot in the meantime.

---

## Branch

Evaluates a condition and returns one downstream task ID to execute. All other downstream branches are set to `skipped`.

```yaml
- task_id: route_by_quality
  operator: branch
  config:
    condition: "{{ xcom('quality_check', 'pass_rate') }} > 0.95"
    if_true: "load_production"
    if_false: "load_quarantine"
  depends_on: [quality_check]
```

**Config keys:**

| Key | Type | Description |
|---|---|---|
| `condition` | string | Template expression. Must evaluate to a boolean (`true`/`false` or truthy/falsy). |
| `if_true` | string | Task ID to run when condition is true. |
| `if_false` | string | Task ID to run when condition is false. |

**Behavior:**
- The returned task ID transitions normally
- All other tasks reachable only through branches not taken → `skipped`
- Skip propagates recursively through `all_success` downstream tasks
- Tasks with `trigger_rule: all_done` still run even if one branch was skipped

---

## Noop

Immediate success. Used as join/fan-in anchors and structural placeholders.

```yaml
- task_id: join
  operator: noop
  depends_on: [branch_a, branch_b, branch_c]
  trigger_rule: all_done
```

**Config:** none

**Behavior:** Transitions to `success` immediately. Useful for:
- Join nodes that consolidate multiple upstream branches
- Placeholder tasks during DAG development
- Anchoring trigger rule logic without executing real work

---

## Templates

Template variables are expanded in operator `config` values before execution.

| Expression | Example value | Description |
|---|---|---|
| `{{ ds }}` | `2026-01-15` | Logical date, `YYYY-MM-DD` |
| `{{ ds_nodash }}` | `20260115` | Logical date without dashes |
| `{{ ts }}` | `2026-01-15T00:00:00Z` | Logical date, RFC3339 |
| `{{ run_id }}` | `scheduled__2026-01-15T02:00:00Z` | Run identifier |
| `{{ dag_id }}` | `etl_pipeline` | DAG identifier |
| `{{ task_id }}` | `transform` | Task identifier |
| `{{ xcom('task', 'key') }}` | `0.97` | XCom value from an upstream task |

Template functions are called without the dot prefix (`{{ ds }}` not `{{ .ds }}`).

XCom access in templates requires the upstream task to have already succeeded and pushed the key. If the key is absent, the template renders an empty string.
