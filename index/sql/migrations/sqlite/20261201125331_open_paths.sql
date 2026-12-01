-- Create index "trees_open_paths" to table: "trees"
CREATE INDEX `trees_open_paths` ON `trees` (`set_id`, `path`) WHERE valid_until IS NULL;
-- Create index "files_open_paths" to table: "files"
CREATE INDEX `files_open_paths` ON `files` (`set_id`, `path`) WHERE valid_until IS NULL;
