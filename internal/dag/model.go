package dag

import "time"

type DAG struct {
	DagID          string     `yaml:"dag_id"`
	Description    string     `yaml:"description"`
	Schedule       string     `yaml:"schedule"`
	StartDate      time.Time  `yaml:"start_date"`
	EndDate        *time.Time `yaml:"end_date"`
	Catchup        bool       `yaml:"catchup"`
	MaxActiveRuns  int        `yaml:"max_active_runs"`
	MaxActiveTasks int        `yaml:"max_active_tasks"`
	DefaultArgs    TaskArgs   `yaml:"default_args"`
	Tags           []string   `yaml:"tags"`
	Tasks          []TaskDef  `yaml:"tasks"`
	Paused         bool       `yaml:"paused"`

	taskMap    map[string]*TaskDef
	upstream   map[string][]string
	downstream map[string][]string
	topoOrder  []string
}

type TaskArgs struct {
	Retries         *int           `yaml:"retries"`
	RetryDelay      *time.Duration `yaml:"retry_delay"`
	RetryBackoff    *bool          `yaml:"retry_backoff"`
	RetryBackoffMax *time.Duration `yaml:"retry_backoff_max"`
	ExecutionTimeout *time.Duration `yaml:"execution_timeout"`
	Pool            string         `yaml:"pool"`
}

type TaskDef struct {
	TaskID          string         `yaml:"task_id"`
	Operator        OperatorType   `yaml:"operator"`
	Config          map[string]any `yaml:"config"`
	DependsOn       []string       `yaml:"depends_on"`
	TriggerRule     TriggerRule    `yaml:"trigger_rule"`
	Retries         *int           `yaml:"retries"`
	RetryDelay      *time.Duration `yaml:"retry_delay"`
	RetryBackoff    *bool          `yaml:"retry_backoff"`
	RetryBackoffMax *time.Duration `yaml:"retry_backoff_max"`
	ExecutionTimeout *time.Duration `yaml:"execution_timeout"`
	Pool            string         `yaml:"pool"`
	Priority        int            `yaml:"priority"`
	DependsOnPast   bool           `yaml:"depends_on_past"`
}

type OperatorType string

const (
	OpShell  OperatorType = "shell"
	OpHTTP   OperatorType = "http"
	OpPython OperatorType = "python"
	OpSensor OperatorType = "sensor"
	OpBranch OperatorType = "branch"
	OpNoop   OperatorType = "noop"
)

type TriggerRule string

const (
	TriggerAllSuccess              TriggerRule = "all_success"
	TriggerAllFailed               TriggerRule = "all_failed"
	TriggerAllDone                 TriggerRule = "all_done"
	TriggerAllDoneMinOneSuccess    TriggerRule = "all_done_min_one_success"
	TriggerOneSuccess              TriggerRule = "one_success"
	TriggerOneFailed               TriggerRule = "one_failed"
	TriggerOneDone                 TriggerRule = "one_done"
	TriggerNoneFailed              TriggerRule = "none_failed"
	TriggerNoneFailedMinOneSuccess TriggerRule = "none_failed_min_one_success"
	TriggerNoneSkipped             TriggerRule = "none_skipped"
	TriggerAlways                  TriggerRule = "always"
)
