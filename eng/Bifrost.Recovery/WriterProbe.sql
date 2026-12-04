SELECT json_build_object(
    'system_identifier', (pg_control_system()).system_identifier::text,
    'instance', current_setting('cluster_name'),
    'timeline', (pg_control_checkpoint()).timeline_id,
    'in_recovery', pg_is_in_recovery(),
    'read_only', current_setting('transaction_read_only') = 'on',
    'synchronous_commit', current_setting('synchronous_commit'),
    'fsync', current_setting('fsync') = 'on',
    'synchronous_standby_names', current_setting('synchronous_standby_names'),
    'receivers', (SELECT coalesce(json_agg(status), '[]'::json) FROM pg_stat_wal_receiver),
    'standbys', (SELECT coalesce(json_agg(json_build_object('id', application_name,
                        'state', state, 'sync_state', sync_state, 'flush_lsn', flush_lsn)), '[]'::json)
                 FROM pg_stat_replication));
