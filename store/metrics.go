package store

import "github.com/rqlite/rqlite/v10/monitor"

// MetricDefinitions returns the definitions keyed by the field names in ExpvarStats.
func MetricDefinitions() map[string]monitor.Definition {
	return map[string]monitor.Definition{
		numSnapshots:                {Type: monitor.Counter, Description: "FSM snapshots successfully created."},
		numSnapshotsFailed:          {Type: monitor.Counter, Description: "FSM snapshot creation attempts recorded as failures."},
		numUserSnapshots:            {Type: monitor.Counter, Description: "Successful application-requested snapshots."},
		numUserSnapshotsFailed:      {Type: monitor.Counter, Description: "Application-requested snapshot operations recorded as failures."},
		numWALSnapshots:             {Type: monitor.Counter, Description: "Successful snapshots triggered by the WAL size threshold."},
		numWALSnapshotsFailed:       {Type: monitor.Counter, Description: "Snapshot attempts triggered by the WAL size threshold that failed."},
		numSnapshotsFull:            {Type: monitor.Counter, Description: "Full FSM snapshots created."},
		numSnapshotsIncremental:     {Type: monitor.Counter, Description: "Incremental FSM snapshots created."},
		numAutoVacuums:              {Type: monitor.Counter, Description: "Successful automatic database vacuums."},
		numAutoVacuumsFailed:        {Type: monitor.Counter, Description: "Automatic database vacuums that failed."},
		autoVacuumDuration:          {Type: monitor.Gauge, Unit: "ms", Description: "Duration of the most recently timed automatic SQLite vacuum."},
		numAutoOptimizes:            {Type: monitor.Counter, Description: "Successful automatic database optimizations."},
		numAutoOptimizesFailed:      {Type: monitor.Counter, Description: "Automatic database optimizations that failed."},
		autoOptimizeDuration:        {Type: monitor.Gauge, Unit: "ms", Description: "Duration of the most recently timed automatic SQLite optimization."},
		numBoots:                    {Type: monitor.Counter, Description: "Successful loads of a database through the store boot operation."},
		numBackups:                  {Type: monitor.Counter, Description: "Successful store backup operations."},
		numLoads:                    {Type: monitor.Counter, Description: "Successful store load operations."},
		numRestores:                 {Type: monitor.Counter, Description: "Successful FSM restores from a Raft snapshot."},
		numRestoresFailed:           {Type: monitor.Counter, Description: "Failed FSM restores from a Raft snapshot."},
		numRestoresStart:            {Type: monitor.Counter, Description: "Startups with snapshots where the local database required a restore."},
		numRestoresStartSkipped:     {Type: monitor.Counter, Description: "Snapshot restores skipped at startup after verifying the local database."},
		numAutoRestores:             {Type: monitor.Counter, Description: "Successful automatic database restores."},
		numAutoRestoresSkipped:      {Type: monitor.Counter, Description: "Automatic database restores skipped by this node."},
		numAutoRestoresFailed:       {Type: monitor.Counter, Description: "Automatic database restores that failed."},
		numRecoveries:               {Type: monitor.Counter, Description: "Store recoveries using a supplied Raft peers configuration."},
		numProviderChecks:           {Type: monitor.Counter, Description: "Backup provider checks of the database's last applied index."},
		numProviderProvides:         {Type: monitor.Counter, Description: "Attempts to supply a database through the backup provider."},
		numProviderProvidesFail:     {Type: monitor.Counter, Description: "Backup provider attempts that returned an error."},
		numUncompressedCommands:     {Type: monitor.Counter, Description: "Raft commands marshaled without compression."},
		numCompressedCommands:       {Type: monitor.Counter, Description: "Raft commands marshaled with compression."},
		numJoins:                    {Type: monitor.Counter, Description: "Successful cluster joins."},
		numIgnoredJoins:             {Type: monitor.Counter, Description: "Join requests ignored because the requested membership already existed."},
		numRemovedBeforeJoins:       {Type: monitor.Counter, Description: "Existing cluster members removed before admitting a join."},
		numRejectedJoins:            {Type: monitor.Counter, Description: "Join requests rejected due to conflicting cluster membership."},
		numDemotes:                  {Type: monitor.Counter, Description: "Successful cluster membership demotions."},
		numIgnoredDemotes:           {Type: monitor.Counter, Description: "Demotion requests ignored because the node was already a nonvoter."},
		numPromotes:                 {Type: monitor.Counter, Description: "Successful cluster membership promotions."},
		numIgnoredPromotes:          {Type: monitor.Counter, Description: "Promotion requests ignored because the node was already a voter."},
		numDBStatsErrors:            {Type: monitor.Counter, Description: "Errors retrieving SQLite diagnostic statistics for the store."},
		numVerifyLeader:             {Type: monitor.Counter, Description: "Successful Raft leadership verifications."},
		numVerifyLeaderFailed:       {Type: monitor.Counter, Description: "Raft leadership verification attempts that failed."},
		verifyLeaderDuration:        {Type: monitor.Gauge, Unit: "ms", Description: "Duration of the most recent successful Raft leadership verification."},
		fsmApplyDuration:            {Type: monitor.Gauge, Unit: "us", Description: "Time spent applying the most recent log entry in the rqlite FSM."},
		snapshotCreateDuration:      {Type: monitor.Gauge, Unit: "ms", Description: "Duration of the most recent successful FSM snapshot creation."},
		snapshotSyncDuration:        {Type: monitor.Gauge, Unit: "ms", Description: "Time spent synchronizing before the most recently timed FSM snapshot."},
		numSnapshotPersists:         {Type: monitor.Counter, Description: "FSM snapshots successfully persisted to their sink."},
		numSnapshotPersistsFailed:   {Type: monitor.Counter, Description: "FSM snapshot persistence attempts that failed."},
		snapshotPersistDuration:     {Type: monitor.Gauge, Unit: "ms", Description: "Duration of the most recent successful FSM snapshot persistence."},
		snapshotCRC32CreateDuration: {Type: monitor.Gauge, Unit: "ms", Description: "Time spent computing the most recently recorded database fingerprint checksum."},
		leaderChangesObserved:       {Type: monitor.Counter, Description: "Leadership notifications delivered to registered local observers."},
		leaderChangesDropped:        {Type: monitor.Counter, Description: "Leadership notifications dropped during delivery to registered local observers."},
		failedHeartbeatObserved:     {Type: monitor.Counter, Description: "Failed peer heartbeat notifications received by this node's Raft observer."},
		nodesReapedOK:               {Type: monitor.Counter, Description: "Unreachable nodes successfully removed from the cluster."},
		nodesReapedFailed:           {Type: monitor.Counter, Description: "Failed attempts to remove an unreachable node from the cluster."},
	}
}

// RaftMetricDefinitions returns the definitions for the local RaftStats fields.
func RaftMetricDefinitions() map[string]monitor.Definition {
	return map[string]monitor.Definition{
		"applied_index": {Type: monitor.Gauge, Description: "Last Raft log index sent to the local FSM. SQLite may still be processing it."},
		"commit_index":  {Type: monitor.Gauge, Description: "Highest Raft log index known to be committed on this node."},
		"role":          {Type: monitor.Info, Description: "Local Raft role: Follower, Candidate, Leader, or Shutdown."},
		"term":          {Type: monitor.Gauge, Description: "Current election term as observed by this node."},
	}
}
