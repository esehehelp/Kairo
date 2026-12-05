package store

const (
	RAMExceededSignal = "ram_exceeded"
	ramExceededReason = "it used more RAM than it declared (ram_bytes), so it was stopped and is not started again: declare more and run it again"
)

func ramExceeded(current currentTaskExecution) bool {
	return current.ExitSignal != nil && *current.ExitSignal == RAMExceededSignal
}

func ramExceededState(current currentTaskExecution) map[string]any {
	state := map[string]any{"reason": ramExceededReason, "execution_id": current.ExecutionID, "exit_code": current.ExitCode, "exit_signal": current.ExitSignal}
	if current.AttemptID != nil {
		state["attempt_id"] = *current.AttemptID
	}
	return state
}
