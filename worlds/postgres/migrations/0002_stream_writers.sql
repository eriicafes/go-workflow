-- How many chunks each writer of a stream has stored, so a write sent again
-- stores none of them twice. It goes with the run's data.
CREATE TABLE workflow.workflow_stream_writers (
	stream_id varchar NOT NULL,
	writer_id varchar NOT NULL,
	run_id varchar NOT NULL,
	stored bigint NOT NULL,
	PRIMARY KEY (stream_id, writer_id)
);
CREATE INDEX workflow_stream_writers_run_id_index ON workflow.workflow_stream_writers (run_id);
