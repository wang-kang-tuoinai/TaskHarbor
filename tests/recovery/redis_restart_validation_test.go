//go:build recovery

package recovery

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"

	taskq "github.com/wang-kang-tuoinai/TaskHarbor"
)

type restartSubmission string

const (
	restartSynced    restartSubmission = "waitaof_confirmed"
	restartConfirmed restartSubmission = "confirmed"
	restartUnknown   restartSubmission = "sent_result_unknown"
	restartNotSent   restartSubmission = "not_sent"
)

type restartPublicRead struct {
	Task    *taskObservation `json:"task,omitempty"`
	Missing bool             `json:"missing,omitempty"`
	Error   string           `json:"error,omitempty"`
}

func observeRestartTasks(ctx context.Context, client *taskq.Client, manifest []expectedTask) map[string]restartPublicRead {
	observed := make(map[string]restartPublicRead, len(manifest))
	for _, task := range manifest {
		info, err := client.GetTask(ctx, task.ID)
		switch {
		case errors.Is(err, taskq.ErrTaskNotFound):
			observed[task.ID] = restartPublicRead{Missing: true}
		case err != nil:
			observed[task.ID] = restartPublicRead{Error: err.Error()}
		default:
			observed[task.ID] = restartPublicRead{Task: &taskObservation{
				ID: info.TaskID, Queue: info.Queue, Status: info.Status,
				Attempts: info.Attempts, MaxRetry: info.MaxRetry, Result: string(info.Result),
			}}
		}
	}
	return observed
}

type restartStateRow struct {
	ID         string            `json:"id"`
	Queue      string            `json:"queue"`
	Submission restartSubmission `json:"submission"`
	Present    bool              `json:"present"`
	Status     string            `json:"status,omitempty"`
	Problems   []string          `json:"problems,omitempty"`
}

type restartClassCount struct {
	Present  int            `json:"present"`
	Missing  int            `json:"missing"`
	Statuses map[string]int `json:"statuses"`
}

type restartStateReport struct {
	Rows     []restartStateRow                       `json:"tasks"`
	Counts   map[restartSubmission]restartClassCount `json:"counts"`
	Problems []string                                `json:"problems"`
}

type indexLocation struct{ queue, index string }

func restartMemberships(state snapshot) map[string]map[indexLocation]int {
	memberships := make(map[string]map[indexLocation]int)
	for queue, indexes := range state.Queues {
		for _, index := range []struct {
			name    string
			members []string
			stride  int
		}{
			{"pending", indexes.Pending, 1}, {"active", indexes.Active, 1},
			{"lease", indexes.Lease, 2}, {"retry", indexes.Retry, 2},
		} {
			for i := 0; i < len(index.members); i += index.stride {
				id := index.members[i]
				if memberships[id] == nil {
					memberships[id] = make(map[indexLocation]int)
				}
				memberships[id][indexLocation{queue, index.name}]++
			}
		}
	}
	return memberships
}

func analyzeRestartState(manifest []expectedTask, baselineCount int, classes map[string]restartSubmission,
	state snapshot, public map[string]restartPublicRead, terminal bool,
) restartStateReport {
	result := restartStateReport{Counts: make(map[restartSubmission]restartClassCount)}
	memberships := restartMemberships(state)
	for i, task := range manifest {
		class := classes[task.ID]
		if i < baselineCount {
			class = restartSynced
		}
		fields := state.Tasks[task.ID]
		row := restartStateRow{ID: task.ID, Queue: task.Queue, Submission: class, Present: len(fields) != 0, Status: fields["status"]}
		row.check(fields, memberships[task.ID], public[task.ID], task, terminal)
		delete(memberships, task.ID)

		count := result.Counts[class]
		if row.Present {
			count.Present++
			if count.Statuses == nil {
				count.Statuses = make(map[string]int)
			}
			count.Statuses[row.Status]++
		} else {
			count.Missing++
		}
		result.Counts[class] = count
		for _, problem := range row.Problems {
			result.Problems = append(result.Problems, fmt.Sprintf("%s: %s", row.ID, problem))
		}
		result.Rows = append(result.Rows, row)
	}
	for id, locations := range memberships {
		for where := range locations {
			result.Problems = append(result.Problems, fmt.Sprintf("%s %s contains ID %q outside the manifest", where.queue, where.index, id))
		}
	}
	sort.Strings(result.Problems)
	return result
}

func (row *restartStateRow) check(fields map[string]string, memberships map[indexLocation]int,
	public restartPublicRead, task expectedTask, terminal bool,
) {
	var expected []string
	switch row.Status {
	case "pending":
		expected = []string{"pending"}
	case "running":
		expected = []string{"active", "lease"}
	case "retry_wait":
		expected = []string{"retry"}
	case "completed", "failed", "canceled":
	default:
		if row.Present {
			row.Problems = append(row.Problems, fmt.Sprintf("invalid snapshot status %q", row.Status))
		}
	}
	if row.Present {
		if row.Submission == restartNotSent {
			row.Problems = append(row.Problems, "request not sent but task exists")
		}
		if fields["task_id"] != task.ID || fields["queue"] != task.Queue {
			row.Problems = append(row.Problems, fmt.Sprintf("snapshot ID=%q queue=%q", fields["task_id"], fields["queue"]))
		}
		for _, field := range []string{"owner_id", "attempt_token"} {
			value, exists := fields[field]
			if row.Status == "running" && value == "" || row.Status != "running" && exists {
				row.Problems = append(row.Problems, fmt.Sprintf("unexpected %s for status %s", field, row.Status))
			}
		}
		if row.Status == "completed" && fields["result"] != task.Result {
			row.Problems = append(row.Problems, fmt.Sprintf("snapshot result=%q want=%q", fields["result"], task.Result))
		}
	} else if row.Submission == restartSynced {
		row.Problems = append(row.Problems, "WAITAOF-protected task missing")
	}
	if public.Error != "" {
		row.Problems = append(row.Problems, "GetTask: "+public.Error)
	} else if row.Present != (public.Task != nil) || !row.Present && !public.Missing {
		row.Problems = append(row.Problems, "GetTask and read-only snapshot disagree on task existence")
	} else if public.Task != nil {
		if public.Task.ID != task.ID || public.Task.Queue != task.Queue {
			row.Problems = append(row.Problems, fmt.Sprintf("GetTask ID=%q queue=%q", public.Task.ID, public.Task.Queue))
		}
		if terminal {
			if err := verifyTaskResults([]expectedTask{task}, map[string]taskObservation{task.ID: *public.Task}, true); err != nil {
				row.Problems = append(row.Problems, err.Error())
			}
			if row.Status != "completed" {
				row.Problems = append(row.Problems, fmt.Sprintf("terminal snapshot status=%q, want completed", row.Status))
			}
		}
	}
	for where, count := range memberships {
		if where.queue != task.Queue || !slices.Contains(expected, where.index) {
			row.Problems = append(row.Problems, fmt.Sprintf("unexpected %s %s membership (count=%d)", where.queue, where.index, count))
		}
	}
	for _, index := range expected {
		if count := memberships[indexLocation{task.Queue, index}]; count != 1 {
			row.Problems = append(row.Problems, fmt.Sprintf("%s %s membership count=%d want=1", task.Queue, index, count))
		}
	}
	sort.Strings(row.Problems)
}
