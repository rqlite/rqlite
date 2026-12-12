package monitor

import "maps"

// Metric types used by the history API. Info covers descriptive values
// such as the Raft role.
const (
	Counter = "counter"
	Gauge   = "gauge"
	Info    = "info"
)

// Definition describes a field's interpretation and the unit of its raw value.
type Definition struct {
	Type        string `json:"type"`
	Unit        string `json:"unit"`
	Description string `json:"description"`
}

// LookupDefinition finds a field by its dotted path relative to a sample's values.
func LookupDefinition(path string) (Definition, bool) {
	d, ok := definitions[path]
	return d, ok
}

// Definitions returns a copy of the built-in definitions keyed by field path.
func Definitions() map[string]Definition {
	return maps.Clone(definitions)
}

var definitions = map[string]Definition{
	"db.backup_sleeps":                    {Counter, "", "Waits between steps of SQLite online backups."},
	"db.backup_step_dones":                {Counter, "", "SQLite backup steps that reported completion."},
	"db.backup_step_errors":               {Counter, "", "Errors reported by SQLite backup steps."},
	"db.checkpoint_busy_errors":           {Counter, "", "Busy checkpoints where the checkpoint manager could not use the WAL."},
	"db.checkpoint_duration_ms":           {Gauge, "ms", "Duration of the last database checkpoint call that returned without an error."},
	"db.checkpoint_errors":                {Counter, "", "Database checkpoint calls that returned an error."},
	"db.checkpoint_invariant_errors":      {Counter, "", "Checkpoint results inconsistent with the checkpoint manager's expected WAL state."},
	"db.checkpoint_partial":               {Counter, "", "Checkpoints where frames were copied but the manager had to track the untruncated WAL."},
	"db.checkpoint_total":                 {Counter, "", "Calls to the WAL checkpoint manager."},
	"db.checkpoint_wal_truncated":         {Counter, "", "Checkpoint manager operations that wrote a compacted WAL and truncated the source WAL."},
	"db.checkpointed_moves":               {Counter, "", "Sum of checkpointed frame counts reported by SQLite, including previously checkpointed frames."},
	"db.checkpoints":                      {Counter, "", "Database checkpoint calls that returned without an error."},
	"db.commit_hooks":                     {Counter, "", "SQLite commit hook invocations."},
	"db.compacted_wal_size":               {Gauge, "By", "Bytes written in the most recent WAL compaction."},
	"db.create_compacted_wal_duration_ms": {Gauge, "ms", "Duration of the most recent successful WAL compaction."},
	"db.dropped_cdc_events":               {Counter, "", "Reserved database counter for dropped change events."},
	"db.execute_transactions":             {Counter, "", "Database execute requests that requested a transaction."},
	"db.execution_errors":                 {Counter, "", "Errors during SQL statement execution on the execute path."},
	"db.executions_force_queries":         {Counter, "", "Executed statements explicitly forced through the query path to return rows."},
	"db.executions":                       {Counter, "", "Statements submitted to the database execute path."},
	"db.open_duration_ms":                 {Gauge, "ms", "Duration of the most recent database open."},
	"db.precompact_wal_size":              {Gauge, "By", "Size of the source WAL at the most recent checkpoint manager size check."},
	"db.preupdates_callback_errors":       {Counter, "", "Errors returned by registered preupdate callbacks."},
	"db.preupdates_errors":                {Counter, "", "Errors constructing changes from SQLite preupdate events."},
	"db.preupdates":                       {Counter, "", "SQLite preupdate hook invocations."},
	"db.queries":                          {Counter, "", "Statements submitted to the database query path, including internal queries."},
	"db.query_errors":                     {Counter, "", "Errors recorded while running database queries."},
	"db.query_transactions":               {Counter, "", "Database query requests that requested a transaction."},
	"db.request_transactions":             {Counter, "", "Unified database requests that requested a transaction."},
	"db.requests":                         {Counter, "", "Statements submitted to the unified database request path."},
	"db.update_hooks_callback_errors":     {Counter, "", "Errors returned by registered update callbacks."},
	"db.update_hooks_errors":              {Counter, "", "Errors constructing changes from SQLite update events."},
	"db.update_hooks":                     {Counter, "", "SQLite update hook invocations."},

	"http.auth_fail":                         {Counter, "", "Permission checks denied by the HTTP service."},
	"http.auth_ok":                           {Counter, "", "Permission checks allowed by the HTTP service."},
	"http.backups":                           {Counter, "", "Requests routed to /db/backup."},
	"http.boot":                              {Counter, "", "Requests routed to /boot."},
	"http.execute_stmts_rx":                  {Counter, "", "SQL statements received by the synchronous execute handler."},
	"http.executions":                        {Counter, "", "Requests routed to /db/execute, including queued writes."},
	"http.leader_not_found":                  {Counter, "", "HTTP operations for which the service could not locate a leader."},
	"http.loads":                             {Counter, "", "Requests routed to /db/load."},
	"http.num_metrics_history":               {Counter, "", "Requests routed to /metrics/history."},
	"http.num_metrics_metadata":              {Counter, "", "Requests routed to /metrics/metadata."},
	"http.num_readyz":                        {Counter, "", "Requests routed to /readyz."},
	"http.num_status":                        {Counter, "", "Requests routed to /status."},
	"http.queries":                           {Counter, "", "Requests routed to /db/query."},
	"http.query_stmts_rx":                    {Counter, "", "SQL statements received by the query handler."},
	"http.queued_executions_failed":          {Counter, "", "Failed attempts to write a queued batch that were followed by a retry."},
	"http.queued_executions_leadership_lost": {Counter, "", "Queued write attempts that lost leadership during commit."},
	"http.queued_executions_no_leader":       {Counter, "", "Queued write attempts that could not locate a leader."},
	"http.queued_executions_not_leader":      {Counter, "", "Queued write attempts rejected because the target was not the leader."},
	"http.queued_executions_num_stmts_rx":    {Counter, "", "Statements drained from the HTTP write queue."},
	"http.queued_executions_num_stmts_tx":    {Counter, "", "Statements in queued batches released after processing, including exhausted retries."},
	"http.queued_executions_ok":              {Counter, "", "Queued batches released after processing, including empty batches and exhausted retries."},
	"http.queued_executions_retry_limited":   {Counter, "", "Queued batches that reached the retry limit."},
	"http.queued_executions_unknown_error":   {Counter, "", "Queued write attempts that returned an unclassified error."},
	"http.queued_executions_wait_timeout":    {Counter, "", "Queued execute requests that timed out waiting for their batch."},
	"http.queued_executions_wait":            {Counter, "", "Queued execute requests that waited for their batch."},
	"http.queued_executions":                 {Counter, "", "Execute requests handled in queued mode."},
	"http.request_stmts_rx":                  {Counter, "", "SQL statements received by the unified request handler."},
	"http.requests":                          {Counter, "", "Requests routed to /db/request."},
	"http.sql_analyze":                       {Counter, "", "Requests routed to /db/sql."},
	"http.tls_cert_fetched":                  {Counter, "", "Calls to fetch the server certificate during TLS negotiation."},
	"http.ui":                                {Counter, "", "Requests routed to the web console file handler."},
	"http.user_optimizes":                    {Counter, "", "Requests routed to /db/optimize."},
	"http.user_reaps":                        {Counter, "", "Requests routed to /reap."},
	"http.user_snapshots":                    {Counter, "", "Requests routed to /snapshot."},

	"raft.applied_index": {Gauge, "", "Last Raft log index sent to the local FSM. SQLite may still be processing it."},
	"raft.commit_index":  {Gauge, "", "Highest Raft log index known to be committed on this node."},
	"raft.role":          {Info, "", "Local Raft role: Follower, Candidate, Leader, or Shutdown."},
	"raft.term":          {Gauge, "", "Current election term as observed by this node."},

	"runtime.GOMAXPROCS":            {Gauge, "", "Maximum number of CPUs that may execute Go code simultaneously."},
	"runtime.memstats.HeapAlloc":    {Gauge, "By", "Bytes in allocated Go heap objects, including unreachable objects awaiting collection."},
	"runtime.memstats.HeapObjects":  {Gauge, "", "Number of allocated Go heap objects."},
	"runtime.memstats.HeapReleased": {Gauge, "By", "Physical memory returned to the OS from idle heap spans."},
	"runtime.memstats.NextGC":       {Gauge, "By", "Target heap size for the next garbage collection."},
	"runtime.memstats.NumGC":        {Counter, "", "Completed Go garbage collection cycles."},
	"runtime.memstats.StackInuse":   {Gauge, "By", "Memory in stack spans."},
	"runtime.memstats.Sys":          {Gauge, "By", "Memory obtained from the OS by the Go runtime, including reserved virtual memory."},
	"runtime.memstats.TotalAlloc":   {Counter, "By", "Heap bytes allocated since process start, including objects subsequently freed."},
	"runtime.num_cpu":               {Gauge, "", "Logical CPUs available to the Go process at startup."},
	"runtime.num_goroutine":         {Gauge, "", "Goroutines currently in the process."},

	"store.auto_optimize_duration":         {Gauge, "ms", "Duration of the most recently timed automatic SQLite optimization."},
	"store.auto_vacuum_duration":           {Gauge, "ms", "Duration of the most recently timed automatic SQLite vacuum."},
	"store.failed_heartbeat_observed":      {Counter, "", "Failed peer heartbeat notifications received by this node's Raft observer."},
	"store.fsm_apply_duration_us":          {Gauge, "us", "Time spent applying the most recent log entry in the rqlite FSM."},
	"store.leader_changes_dropped":         {Counter, "", "Leadership notifications dropped during delivery to registered local observers."},
	"store.leader_changes_observed":        {Counter, "", "Leadership notifications delivered to registered local observers."},
	"store.nodes_reaped_failed":            {Counter, "", "Failed attempts to remove an unreachable node from the cluster."},
	"store.nodes_reaped_ok":                {Counter, "", "Unreachable nodes successfully removed from the cluster."},
	"store.num_auto_optimizes_failed":      {Counter, "", "Automatic database optimizations that failed."},
	"store.num_auto_optimizes":             {Counter, "", "Successful automatic database optimizations."},
	"store.num_auto_restores_failed":       {Counter, "", "Automatic database restores that failed."},
	"store.num_auto_restores_skipped":      {Counter, "", "Automatic database restores skipped by this node."},
	"store.num_auto_restores":              {Counter, "", "Successful automatic database restores."},
	"store.num_auto_vacuums_failed":        {Counter, "", "Automatic database vacuums that failed."},
	"store.num_auto_vacuums":               {Counter, "", "Successful automatic database vacuums."},
	"store.num_backups":                    {Counter, "", "Successful store backup operations."},
	"store.num_boots":                      {Counter, "", "Successful loads of a database through the store boot operation."},
	"store.num_compressed_commands":        {Counter, "", "Raft commands marshaled with compression."},
	"store.num_db_stats_errors":            {Counter, "", "Errors retrieving SQLite diagnostic statistics for the store."},
	"store.num_demotes":                    {Counter, "", "Successful cluster membership demotions."},
	"store.num_ignored_demotes":            {Counter, "", "Demotion requests ignored because the node was already a nonvoter."},
	"store.num_ignored_joins":              {Counter, "", "Join requests ignored because the requested membership already existed."},
	"store.num_ignored_promotes":           {Counter, "", "Promotion requests ignored because the node was already a voter."},
	"store.num_joins":                      {Counter, "", "Successful cluster joins."},
	"store.num_loads":                      {Counter, "", "Successful store load operations."},
	"store.num_promotes":                   {Counter, "", "Successful cluster membership promotions."},
	"store.num_provider_checks":            {Counter, "", "Backup provider checks of the database's last applied index."},
	"store.num_provider_provides_fail":     {Counter, "", "Backup provider attempts that returned an error."},
	"store.num_provider_provides":          {Counter, "", "Attempts to supply a database through the backup provider."},
	"store.num_recoveries":                 {Counter, "", "Store recoveries using a supplied Raft peers configuration."},
	"store.num_rejected_joins":             {Counter, "", "Join requests rejected due to conflicting cluster membership."},
	"store.num_removed_before_joins":       {Counter, "", "Existing cluster members removed before admitting a join."},
	"store.num_restores_failed":            {Counter, "", "Failed FSM restores from a Raft snapshot."},
	"store.num_restores_start_skipped":     {Counter, "", "Snapshot restores skipped at startup after verifying the local database."},
	"store.num_restores_start":             {Counter, "", "Startups with snapshots where the local database required a restore."},
	"store.num_restores":                   {Counter, "", "Successful FSM restores from a Raft snapshot."},
	"store.num_snapshot_persists_failed":   {Counter, "", "FSM snapshot persistence attempts that failed."},
	"store.num_snapshot_persists":          {Counter, "", "FSM snapshots successfully persisted to their sink."},
	"store.num_snapshots_failed":           {Counter, "", "FSM snapshot creation attempts recorded as failures."},
	"store.num_snapshots_full":             {Counter, "", "Full FSM snapshots created."},
	"store.num_snapshots_incremental":      {Counter, "", "Incremental FSM snapshots created."},
	"store.num_snapshots":                  {Counter, "", "FSM snapshots successfully created."},
	"store.num_uncompressed_commands":      {Counter, "", "Raft commands marshaled without compression."},
	"store.num_user_snapshots_failed":      {Counter, "", "Application-requested snapshot operations recorded as failures."},
	"store.num_user_snapshots":             {Counter, "", "Successful application-requested snapshots."},
	"store.num_verify_leader_failed":       {Counter, "", "Raft leadership verification attempts that failed."},
	"store.num_verify_leader":              {Counter, "", "Successful Raft leadership verifications."},
	"store.num_wal_snapshots_failed":       {Counter, "", "Snapshot attempts triggered by the WAL size threshold that failed."},
	"store.num_wal_snapshots":              {Counter, "", "Successful snapshots triggered by the WAL size threshold."},
	"store.snapshot_crc32_create_duration": {Gauge, "ms", "Time spent computing the most recently recorded database fingerprint checksum."},
	"store.snapshot_create_duration":       {Gauge, "ms", "Duration of the most recent successful FSM snapshot creation."},
	"store.snapshot_persist_duration":      {Gauge, "ms", "Duration of the most recent successful FSM snapshot persistence."},
	"store.snapshot_sync_duration":         {Gauge, "ms", "Time spent synchronizing before the most recently timed FSM snapshot."},
	"store.verify_leader_duration":         {Gauge, "ms", "Duration of the most recent successful Raft leadership verification."},
}
