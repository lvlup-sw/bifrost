SELECT json_build_object(
    'system_identifier', (pg_control_system()).system_identifier::text,
    'instance', current_setting('cluster_name'),
    'paused', CASE WHEN pg_is_in_recovery() THEN pg_get_wal_replay_pause_state() = 'paused' ELSE false END,
    'read_only', current_setting('transaction_read_only') = 'on',
    'in_recovery', pg_is_in_recovery(),
    'replay_lsn', pg_last_wal_replay_lsn(),
    'target_name', current_setting('recovery_target_name'),
    'target_lsn', current_setting('recovery_target_lsn'),
    'target_timeline', current_setting('recovery_target_timeline'),
    'target_action', current_setting('recovery_target_action'),
    'primary_disconnected', current_setting('primary_conninfo') = '',
    'receivers', (SELECT count(*) FROM pg_stat_wal_receiver));
