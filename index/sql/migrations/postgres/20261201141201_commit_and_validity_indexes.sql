-- Create index "commits_tombstoned" to table: "commits"
CREATE INDEX CONCURRENTLY "commits_tombstoned" ON "commits" ("set_id", "tombstoned_at") WHERE (tombstoned_at IS NOT NULL);
-- Create index "commits_untombstoned" to table: "commits"
CREATE INDEX CONCURRENTLY "commits_untombstoned" ON "commits" ("set_id", "received_at") WHERE (tombstoned_at IS NULL);
-- Create index "files_by_valid_until" to table: "files"
CREATE INDEX CONCURRENTLY "files_by_valid_until" ON "files" ("set_id", "valid_until", "valid_from");
-- Create index "trees_by_valid_until" to table: "trees"
CREATE INDEX CONCURRENTLY "trees_by_valid_until" ON "trees" ("set_id", "valid_until", "valid_from");
