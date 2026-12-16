package db

import "github.com/rqlite/rqlite/v10/monitor"

// MetricDefinitions returns the definitions keyed by the field names in ExpvarStats.
func MetricDefinitions() map[string]monitor.Definition {
	return map[string]monitor.Definition{
		openDuration:                 {Type: monitor.Gauge, Unit: "ms", Description: "Duration of the most recent database open."},
		numCheckpoints:               {Type: monitor.Counter, Description: "Database checkpoint calls that returned without an error."},
		numCheckpointErrors:          {Type: monitor.Counter, Description: "Database checkpoint calls that returned an error."},
		numCheckpointedMoves:         {Type: monitor.Counter, Description: "Sum of checkpointed frame counts reported by SQLite, including previously checkpointed frames."},
		checkpointDuration:           {Type: monitor.Gauge, Unit: "ms", Description: "Duration of the last database checkpoint call that returned without an error."},
		createCompactedWALDuration:   {Type: monitor.Gauge, Unit: "ms", Description: "Duration of the most recent successful WAL compaction."},
		preCompactWALSize:            {Type: monitor.Gauge, Unit: "By", Description: "Size of the source WAL at the most recent checkpoint manager size check."},
		compactedWALSize:             {Type: monitor.Gauge, Unit: "By", Description: "Bytes written in the most recent WAL compaction."},
		numCheckpointTotal:           {Type: monitor.Counter, Description: "Calls to the WAL checkpoint manager."},
		numCheckpointBusyErrors:      {Type: monitor.Counter, Description: "Busy checkpoints where the checkpoint manager could not use the WAL."},
		numCheckpointInvariantErrors: {Type: monitor.Counter, Description: "Checkpoint results inconsistent with the checkpoint manager's expected WAL state."},
		numCheckpointPartial:         {Type: monitor.Counter, Description: "Checkpoints where frames were copied but the manager had to track the untruncated WAL."},
		numCheckpointWALTruncated:    {Type: monitor.Counter, Description: "Checkpoint manager operations that wrote a compacted WAL and truncated the source WAL."},
		numExecutions:                {Type: monitor.Counter, Description: "Statements submitted to the database execute path."},
		numExecutionErrors:           {Type: monitor.Counter, Description: "Errors during SQL statement execution on the execute path."},
		numExecutionsForceQueries:    {Type: monitor.Counter, Description: "Executed statements explicitly forced through the query path to return rows."},
		numQueries:                   {Type: monitor.Counter, Description: "Statements submitted to the database query path, including internal queries."},
		numQueryErrors:               {Type: monitor.Counter, Description: "Errors recorded while running database queries."},
		numRequests:                  {Type: monitor.Counter, Description: "Statements submitted to the unified database request path."},
		numETx:                       {Type: monitor.Counter, Description: "Database execute requests that requested a transaction."},
		numQTx:                       {Type: monitor.Counter, Description: "Database query requests that requested a transaction."},
		numRTx:                       {Type: monitor.Counter, Description: "Unified database requests that requested a transaction."},
		numBackupStepErrors:          {Type: monitor.Counter, Description: "Errors reported by SQLite backup steps."},
		numBackupStepDones:           {Type: monitor.Counter, Description: "SQLite backup steps that reported completion."},
		numBackupSleeps:              {Type: monitor.Counter, Description: "Waits between steps of SQLite online backups."},
		numPreupdates:                {Type: monitor.Counter, Description: "SQLite preupdate hook invocations."},
		numPreupdatesErrors:          {Type: monitor.Counter, Description: "Errors constructing changes from SQLite preupdate events."},
		numPreupdatesCBErrors:        {Type: monitor.Counter, Description: "Errors returned by registered preupdate callbacks."},
		numUpdateHooks:               {Type: monitor.Counter, Description: "SQLite update hook invocations."},
		numUpdateHooksCBErrors:       {Type: monitor.Counter, Description: "Errors returned by registered update callbacks."},
		numUpdateHooksErrors:         {Type: monitor.Counter, Description: "Errors constructing changes from SQLite update events."},
		numCommitHooks:               {Type: monitor.Counter, Description: "SQLite commit hook invocations."},
		cdcDroppedEvents:             {Type: monitor.Counter, Description: "Reserved database counter for dropped change events."},
	}
}
