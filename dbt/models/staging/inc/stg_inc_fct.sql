{{ get_versioned_slice(
    'raw', 'a_fact',
    ['pk', 'bk_rest', 'processed_dttm'],
    left_version_id=var('prev_wm'),
    unique_cols=['pk'],
    right_version_id=var('wm')
) }}