{{ get_versioned_slice('raw', 'a_fact', ['pk', 'bk_rest', 'processed_dttm'], unique_cols=['pk'], right_version_id=var('wm')) }}
