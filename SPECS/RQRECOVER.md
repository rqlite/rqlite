# rqrecover - a command line tool for repairing rqlite systems

## Usage

rqrecover -help

Usage: rqrecover [flags] <command>

Commands:
 peers - asks a set of questions and then generates a peers.json file, and writes it to the data directory. In other words it walks an operator through this entire process: https://rqlite.io/docs/clustering/general-guidelines/#recovering-a-cluster-that-has-permanently-lost-quorum. This command takes a sub command which is the data directory. E.g. rqrecover peers ~/data.1

 remediate - to deal with a committed SQL command in the log which has caused a node to exit due to getting fatal error from SQLite. This tool takes a sub command which is the data directory. E.g. rqrecover remediate ~data.1. This command will look for a quarantine file, decode it, and walk the operator through repair. Repair will involve displaying the contents of the problematic log entry and offering to truncate the log. You can see the quarantine specification in store/quarantine.go.

 ## Existing idea

 Check out https://github.com/rqlite/rqlite/pull/3038/ for a similar idea, but which won't merge.
