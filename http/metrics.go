package http

import "github.com/rqlite/rqlite/v10/monitor"

// MetricDefinitions returns the definitions keyed by the field names in ExpvarStats.
func MetricDefinitions() map[string]monitor.Definition {
	return map[string]monitor.Definition{
		numLeaderNotFound:                 {Type: monitor.Counter, Description: "HTTP operations for which the service could not locate a leader."},
		numUI:                             {Type: monitor.Counter, Description: "Requests routed to the web console file handler."},
		numExecutions:                     {Type: monitor.Counter, Description: "Requests routed to /db/execute, including queued writes."},
		numExecuteStmtsRx:                 {Type: monitor.Counter, Description: "SQL statements received by the synchronous execute handler."},
		numQueuedExecutions:               {Type: monitor.Counter, Description: "Execute requests handled in queued mode."},
		numQueuedExecutionsOK:             {Type: monitor.Counter, Description: "Queued batches released after processing, including empty batches and exhausted retries."},
		numQueuedExecutionsStmtsRx:        {Type: monitor.Counter, Description: "Statements drained from the HTTP write queue."},
		numQueuedExecutionsStmtsTx:        {Type: monitor.Counter, Description: "Statements in queued batches released after processing, including exhausted retries."},
		numQueuedExecutionsNoLeader:       {Type: monitor.Counter, Description: "Queued write attempts that could not locate a leader."},
		numQueuedExecutionsNotLeader:      {Type: monitor.Counter, Description: "Queued write attempts rejected because the target was not the leader."},
		numQueuedExecutionsLeadershipLost: {Type: monitor.Counter, Description: "Queued write attempts that lost leadership during commit."},
		numQueuedExecutionsUnknownError:   {Type: monitor.Counter, Description: "Queued write attempts that returned an unclassified error."},
		numQueuedExecutionsFailed:         {Type: monitor.Counter, Description: "Failed attempts to write a queued batch that were followed by a retry."},
		numQueuedExecutionsRetryLimited:   {Type: monitor.Counter, Description: "Queued batches that reached the retry limit."},
		numQueuedExecutionsWait:           {Type: monitor.Counter, Description: "Queued execute requests that waited for their batch."},
		numQueuedExecutionsWaitTimeout:    {Type: monitor.Counter, Description: "Queued execute requests that timed out waiting for their batch."},
		numQueries:                        {Type: monitor.Counter, Description: "Requests routed to /db/query."},
		numQueryStmtsRx:                   {Type: monitor.Counter, Description: "SQL statements received by the query handler."},
		numRequests:                       {Type: monitor.Counter, Description: "Requests routed to /db/request."},
		numRequestStmtsRx:                 {Type: monitor.Counter, Description: "SQL statements received by the unified request handler."},
		numReadyz:                         {Type: monitor.Counter, Description: "Requests routed to /readyz."},
		numStatus:                         {Type: monitor.Counter, Description: "Requests routed to /status."},
		numMetricsHistory:                 {Type: monitor.Counter, Description: "Requests routed to /metrics/history."},
		numMetricsMetadata:                {Type: monitor.Counter, Description: "Requests routed to /metrics/metadata."},
		numBackups:                        {Type: monitor.Counter, Description: "Requests routed to /db/backup."},
		numLoad:                           {Type: monitor.Counter, Description: "Requests routed to /db/load."},
		numBoot:                           {Type: monitor.Counter, Description: "Requests routed to /boot."},
		numSnapshots:                      {Type: monitor.Counter, Description: "Requests routed to /snapshot."},
		numOptimizes:                      {Type: monitor.Counter, Description: "Requests routed to /db/optimize."},
		numReaps:                          {Type: monitor.Counter, Description: "Requests routed to /reap."},
		numSQLAnalyze:                     {Type: monitor.Counter, Description: "Requests routed to /db/sql."},
		numAuthOK:                         {Type: monitor.Counter, Description: "Permission checks allowed by the HTTP service."},
		numAuthFail:                       {Type: monitor.Counter, Description: "Permission checks denied by the HTTP service."},
		numTLSCertFetched:                 {Type: monitor.Counter, Description: "Calls to fetch the server certificate during TLS negotiation."},
	}
}
